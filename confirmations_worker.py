# confirmations_worker.py

import os
import time
import requests
import pandas as pd
from dotenv import load_dotenv
from joblib import Parallel, delayed, cpu_count
from threading import RLock
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

try:
    from tqdm.auto import tqdm
except Exception:
    def tqdm(*args, **kwargs):
        class _Null:
            def update(self, *a, **k): pass
            def close(self): pass
            def set_postfix_str(self, *a, **k): pass
        return _Null()

load_dotenv()

ETHERSCAN_API_KEY = os.getenv("ETHERSCAN_API_KEY", "").strip()

BLOCKSTREAM_BASE = "https://blockstream.info/api"
SOCHAIN_BASE     = "https://sochain.com/api/v2"
ETHERSCAN_BASE   = "https://api.etherscan.io/api"

ERC20_CONTRACTS = {
    "USDT": "0xdAC17F958D2ee523a2206206994597C13D831ec7",
    "USDC": "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606EB48",
}

REQ_TIMEOUT       = 20
RATE_SLEEP        = 0.1
SUPPORTED_CURRENCIES = {"BTC", "LTC", "ETH", "USDC", "USDT"}

REQ_TIMEOUTS = {"BTC": 8, "ETH": 20, "USDT": 20, "USDC": 20, "LTC": 6}
STALL_TIMEOUT_SECS = {"BTC": 30, "ETH": 30, "USDT": 20, "USDC": 20, "LTC": 12}
MAX_TOTAL_SECS = {"BTC": None, "ETH": 600, "USDT": 300, "USDC": 300, "LTC": 180}
COIN_RATE_SLEEP  = {"BTC": RATE_SLEEP, "ETH": RATE_SLEEP, "USDT": RATE_SLEEP, "USDC": RATE_SLEEP, "LTC": 0.15}


def _make_session(for_coin: str | None = None) -> requests.Session:
    s = requests.Session()
    s.headers.update({"User-Agent": "Confirmations Checker/1.0"})
    if for_coin in ("BTC", "LTC"):
        retry = Retry(total=2, backoff_factor=0.4,
                      status_forcelist=(429, 500, 502, 503, 504),
                      allowed_methods=frozenset(["GET"]), raise_on_status=False)
    else:
        retry = Retry(total=3, backoff_factor=0.5,
                      status_forcelist=(429, 500, 502, 503, 504),
                      allowed_methods=frozenset(["GET"]), raise_on_status=False)
    adapter = HTTPAdapter(max_retries=retry, pool_connections=50, pool_maxsize=50)
    s.mount("https://", adapter)
    s.mount("http://", adapter)
    return s


def _btc_tip_height(session: requests.Session, timeout: int | None = None) -> int:
    t = timeout or REQ_TIMEOUTS.get("BTC", REQ_TIMEOUT)
    r = session.get(f"{BLOCKSTREAM_BASE}/blocks/tip/height", timeout=t)
    r.raise_for_status()
    return int(r.text)

def _btc_latest_incoming_confirmations(address: str, session: requests.Session, tip_height: int | None = None, max_pages: int = 1) -> int:
    t = REQ_TIMEOUTS.get("BTC", REQ_TIMEOUT)
    tip = tip_height if tip_height is not None else _btc_tip_height(session, timeout=t)
    last_seen_txid = None
    for _ in range(max_pages):
        url = f"{BLOCKSTREAM_BASE}/address/{address}/txs" if last_seen_txid is None else f"{BLOCKSTREAM_BASE}/address/{address}/txs/chain/{last_seen_txid}"
        rr = session.get(url, timeout=t)
        rr.raise_for_status()
        txs = rr.json()
        if not txs:
            break
        for tx in txs:
            for vout in tx.get("vout", []):
                if vout.get("scriptpubkey_address") == address:
                    status = tx.get("status", {})
                    if not status.get("confirmed"):
                        return 0
                    bh = status.get("block_height")
                    if bh is None:
                        return 0
                    return max(0, tip - int(bh) + 1)
        last_seen_txid = txs[-1]["txid"]
        time.sleep(RATE_SLEEP)
    return 0


def _ltc_healthcheck(session: requests.Session, tries: int = 2, timeout: float = 3.0) -> bool:
    url = f"{SOCHAIN_BASE}/get_info/LTC"
    for _ in range(tries):
        try:
            r = session.get(url, timeout=timeout)
            if r.ok:
                return True
        except requests.RequestException:
            pass
    return False

def _ltc_latest_incoming_confirmations(address: str, session: requests.Session, max_pages: int = 1) -> int:
    url = f"{SOCHAIN_BASE}/get_tx_received/LTC/{address}"
    try:
        rr = session.get(url, timeout=REQ_TIMEOUTS.get("LTC", REQ_TIMEOUT))
        rr.raise_for_status()
        data = rr.json()
    except (requests.exceptions.RequestException, ValueError):
        return 0
    if data.get("status") != "success":
        return 0
    txs = data.get("data", {}).get("txs", []) or []
    if not txs:
        return 0
    try:
        conf = int(txs[0].get("confirmations", 0))
    except (TypeError, ValueError):
        conf = 0
    return max(0, conf)


def _eth_latest_block(session: requests.Session) -> int:
    if not ETHERSCAN_API_KEY:
        raise RuntimeError("Falta ETHERSCAN_API_KEY en .env para consultas a Ethereum.")
    params = {"module": "proxy", "action": "eth_blockNumber", "apikey": ETHERSCAN_API_KEY}
    rr = session.get(ETHERSCAN_BASE, params=params, timeout=REQ_TIMEOUTS.get("ETH", REQ_TIMEOUT))
    rr.raise_for_status()
    val = rr.json().get("result")
    return int(val, 16)

def _eth_latest_incoming_confirmations(address: str, session: requests.Session) -> int:
    if not ETHERSCAN_API_KEY:
        raise RuntimeError("Falta ETHERSCAN_API_KEY en .env para consultas a Ethereum.")
    params = {
        "module": "account", "action": "txlist", "address": address,
        "startblock": 0, "endblock": 99999999, "sort": "desc", "apikey": ETHERSCAN_API_KEY,
    }
    rr = session.get(ETHERSCAN_BASE, params=params, timeout=REQ_TIMEOUTS.get("ETH", REQ_TIMEOUT))
    rr.raise_for_status()
    res = rr.json()
    if res.get("status") == "0" and res.get("message") == "No transactions found":
        return 0
    txs = res.get("result", []) or []
    for tx in txs:
        if tx.get("to", "").lower() == address.lower():
            conf = int(tx.get("confirmations", "0"))
            return max(0, conf)
    return 0

def _erc20_latest_incoming_confirmations(symbol: str, address: str, session: requests.Session) -> int:
    if not ETHERSCAN_API_KEY:
        raise RuntimeError("Falta ETHERSCAN_API_KEY en .env para consultas a ERC-20.")
    contract = ERC20_CONTRACTS.get(symbol.upper())
    if not contract:
        return 0
    params = {
        "module": "account", "action": "tokentx",
        "contractaddress": contract, "address": address,
        "page": 1, "offset": 25, "sort": "desc", "apikey": ETHERSCAN_API_KEY,
    }
    rr = session.get(ETHERSCAN_BASE, params=params, timeout=REQ_TIMEOUTS.get(symbol.upper(), REQ_TIMEOUT))
    rr.raise_for_status()
    res = rr.json()
    if res.get("status") == "0" and res.get("message") == "No transactions found":
        return 0
    txs = res.get("result", []) or []
    for tx in txs:
        if tx.get("to", "").lower() == address.lower():
            conf = int(tx.get("confirmations", "0"))
            return max(0, conf)
    return 0


def _confirmations_for_row(currency: str, address: str, session: requests.Session) -> int:
    cur = (currency or "").upper().strip()
    addr = (address or "").strip()
    if not cur or not addr:
        return 0
    try:
        if cur == "BTC":
            return _btc_latest_incoming_confirmations(addr, session=session)
        elif cur == "LTC":
            return _ltc_latest_incoming_confirmations(addr, session=session)
        elif cur == "ETH":
            return _eth_latest_incoming_confirmations(addr, session=session)
        elif cur in ("USDT", "USDC"):
            return _erc20_latest_incoming_confirmations(cur, addr, session=session)
        else:
            return 0
    except Exception:
        return 0


def _process_currency_group(
    df_group: pd.DataFrame,
    currency: str,
    pbar_total,
    pbar_group,
    lock: RLock,
    show_progress: bool = False
) -> pd.DataFrame:
    df_group = df_group.copy()
    cache: dict[str, int] = {}
    session = _make_session(for_coin=currency)

    stall_timeout = STALL_TIMEOUT_SECS.get(currency, 30)
    max_total = MAX_TOTAL_SECS.get(currency, None)
    tick_sleep = COIN_RATE_SLEEP.get(currency, RATE_SLEEP)

    if currency == "LTC":
        if not _ltc_healthcheck(session, tries=2, timeout=3.0):
            remaining = len(df_group)
            if show_progress:
                with lock:
                    pbar_group.update(remaining)
                    pbar_total.update(remaining)
            df_group["Confirmations"] = 0
            return df_group

    btc_tip = None
    if currency == "BTC":
        try:
            btc_tip = _btc_tip_height(session)
        except Exception:
            btc_tip = None

    def _tick(n: int = 1):
        if show_progress:
            with lock:
                pbar_group.update(n)
                pbar_total.update(n)

    t0 = time.perf_counter()
    last_progress = t0
    errs = 0
    max_errs = 8

    confs = []
    for i, (_, row) in enumerate(df_group.iterrows(), start=1):
        now = time.perf_counter()

        if (max_total is not None) and (now - t0 > max_total):
            remaining = len(df_group) - len(confs)
            if remaining > 0:
                confs.extend([0] * remaining)
                _tick(remaining)
            break

        if now - last_progress > stall_timeout:
            remaining = len(df_group) - len(confs)
            if remaining > 0:
                confs.extend([0] * remaining)
                _tick(remaining)
            break

        addr = (row.get("Address") or "").strip()
        if not addr:
            confs.append(0)
            _tick(1)
            last_progress = time.perf_counter()
            continue

        if addr in cache:
            conf = cache[addr]
        else:
            try:
                if currency == "BTC":
                    conf = _btc_latest_incoming_confirmations(addr, session=session, tip_height=btc_tip)
                else:
                    conf = _confirmations_for_row(currency, addr, session=session)
            except Exception:
                conf = 0
                errs += 1
                if errs >= max_errs:
                    remaining = len(df_group) - len(confs) - 1
                    confs.append(conf)
                    _tick(1)
                    if remaining > 0:
                        confs.extend([0] * remaining)
                        _tick(remaining)
                    break
            cache[addr] = conf

        confs.append(conf)
        time.sleep(tick_sleep)
        _tick(1)
        last_progress = time.perf_counter()

        if show_progress and i % 10 == 0:
            elapsed = last_progress - t0
            rate = (i / elapsed) if elapsed > 0 else 0.0
            with lock:
                pbar_group.set_postfix_str(f"{rate:.2f} tx/s")

    if len(confs) < len(df_group):
        confs.extend([0] * (len(df_group) - len(confs)))

    df_group["Confirmations"] = confs
    return df_group


def add_and_filter_confirmations_parallel(df: pd.DataFrame, n_jobs: int | str = "auto", progress: bool = False) -> pd.DataFrame:
    if df is None or df.empty:
        return df

    if "Currency" not in df.columns or "Address" not in df.columns:
        raise ValueError("El DataFrame debe contener las columnas 'Currency' y 'Address'.")

    tmp = df.copy()
    tmp["Currency"] = tmp["Currency"].astype(str).str.upper().str.strip()
    tmp["Address"]  = tmp["Address"].astype(str).str.strip()

    valid = tmp[tmp["Currency"].isin(SUPPORTED_CURRENCIES) & tmp["Address"].astype(bool)].reset_index(drop=True)
    if valid.empty:
        return tmp.assign(Confirmations=pd.Series(dtype=int))[0:0]

    groups = {cur: g for cur, g in valid.groupby("Currency")}

    if n_jobs == "auto":
        n_jobs_eff = min(len(groups), max(1, cpu_count()))
    else:
        n_jobs_eff = max(1, int(n_jobs))

    lock = RLock()
    if progress:
        pbar_total = tqdm(total=len(valid), desc="Total", unit="tx", position=0, leave=True, dynamic_ncols=True)
        group_bars = {
            cur: tqdm(total=len(groups[cur]), desc=f"{cur}", unit="tx", position=i, leave=True, dynamic_ncols=True)
            for i, cur in enumerate(sorted(groups.keys()), start=1)
        }
    else:
        class _NullBar:
            def update(self, *a, **k): pass
            def close(self): pass
            def set_postfix_str(self, *a, **k): pass
        pbar_total = _NullBar()
        group_bars = {cur: _NullBar() for cur in groups}

    try:
        results = Parallel(n_jobs=n_jobs_eff, backend="threading", prefer="threads")(
            delayed(_process_currency_group)(
                groups[cur],
                cur,
                pbar_total,
                group_bars.get(cur),
                lock,
                progress
            )
            for cur in groups
        )
    finally:
        for bar in group_bars.values():
            bar.close()
        pbar_total.close()

    out = pd.concat(results, axis=0, ignore_index=True)
    out = out[out["Confirmations"] >= 1].reset_index(drop=True)
    return out


def process_confirmations(df: pd.DataFrame, n_jobs: int | str = "auto", progress: bool = False) -> pd.DataFrame:
    return add_and_filter_confirmations_parallel(df, n_jobs=n_jobs, progress=progress)
