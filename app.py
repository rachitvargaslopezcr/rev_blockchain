from shiny import App, ui, render, reactive
import pandas as pd
from io import BytesIO
from confirmations_worker import process_confirmations

def previsual(df: pd.DataFrame) -> pd.DataFrame:
    return df.head(10)

def to_excel_bytes(df: pd.DataFrame, sheet_name: str = "Preprocesado") -> bytes:
    bio = BytesIO()
    with pd.ExcelWriter(bio, engine="openpyxl") as writer:
        (df if df is not None else pd.DataFrame()).to_excel(writer, index=False, sheet_name=sheet_name[:31])
    bio.seek(0)
    return bio.read()

app_ui = ui.page_fluid(
    ui.tags.style("""
        :root { --bg:#f6f7fb; --card:#ffffff; --ink:#16181d; --muted:#6b7280; --border:#e6e7eb; --accent:#0ea5e9; --accent-2:#0284c7; }
        body { margin:0; background:var(--bg); color:var(--ink); font-family:ui-sans-serif,-apple-system,Segoe UI,Roboto,Helvetica,Arial; }
        .content-shell { min-height: calc(100vh - 120px); display:flex; align-items:center; justify-content:center; }
        .container-card { width:min(1100px,92vw); background:var(--card); border:1px solid var(--border); border-radius:16px; box-shadow:0 10px 28px rgba(0,0,0,.06); padding:24px 24px 20px; }
        .header-center { text-align:center; }
        .subtitle { color:var(--muted); text-align:center; margin-top:6px; }
        .row-center { display:flex; justify-content:center; align-items:center; gap:10px; flex-wrap:wrap; }
        .spacer-8 { height:8px; } .spacer-12 { height:12px; } .spacer-16 { height:16px; } .spacer-20 { height:20px; }
        .table-wrapper { overflow-x:auto; margin-top:12px; }
        table { border-collapse:collapse; min-width:100%; }
        th,td { border:1px solid var(--border); padding:8px 10px; text-align:center; white-space:nowrap; }
        th { background:#f3f4f6; }
        #file_upload { max-width:520px; width:100%; }
        #run_process, #download_data { appearance:none; background:var(--accent) !important; color:#fff !important; border:none !important; border-radius:12px !important; padding:10px 18px !important; font-weight:700 !important; transition:transform .04s ease; }
        #run_process:hover, #download_data:hover { background:var(--accent-2) !important; }
        #run_process:active, #download_data:active { transform:translateY(1px); }
    """),
    ui.navset_tab(
        ui.nav_panel(
            "Introducción",
            ui.div({"class": "content-shell"},
                ui.div({"class": "container-card"},
                    ui.div({"class": "header-center"},
                        ui.h2("Bienvenido"),
                        ui.p({"class": "subtitle"}, "Sube un archivo para ver el resultado en pantalla y luego descargarlo en Excel.")
                    ),
                    ui.div({"class": "spacer-12"}),
                    ui.p({"class":"subtitle"}, "Columnas: caJournal_Id, Selected, Processor, Type, Status, DateTrans, Currency, Address"),
                    ui.div({"class": "spacer-16"}),
                    ui.div({"class": "table-wrapper"}, ui.output_table("tabla_ejemplo"))
                )
            )
        ),
        ui.nav_panel(
            "Procesar Excel",
            ui.div({"class": "content-shell"},
                ui.div({"class": "container-card"},
                    ui.div({"class": "header-center"},
                        ui.h2("Cargar, procesar y descargar"),
                        ui.p({"class":"subtitle"}, "Adjunta .xlsx/.xls/.csv → previsualiza → procesa → descarga Excel.")
                    ),
                    ui.div({"class": "spacer-16"}),
                    ui.div({"class":"row-center"},
                        ui.input_file("file_upload", "Selecciona un archivo", accept=".xlsx,.xls,.csv", multiple=False),
                        ui.input_action_button("run_process", "Procesar")
                    ),
                    ui.div({"class": "spacer-12"}),
                    ui.p({"class": "subtitle"}, "Vista previa (primeras filas)"),
                    ui.div({"class": "table-wrapper"}, ui.output_table("preview_table")),
                    ui.div({"class": "spacer-20"}),
                    ui.p({"class": "subtitle"}, "Resultado procesado"),
                    ui.div({"class": "table-wrapper"}, ui.output_table("result_table")),
                    ui.div({"class":"row-center"}, ui.download_button("download_data", "Descargar Excel"))
                )
            )
        ),
    )
)

def server(input, output, session):

    # ---------- Tabla de ejemplo en la Introducción ----------
    @output
    @render.table
    def tabla_ejemplo():
        # 👇👇👇  AÑADE / EDITA TUS FILAS AQUÍ  👇👇👇
        ejemplo = pd.DataFrame({
            "caJournal_Id": [64735161, 64735132, 64735130],          # ID (int/str)
            "Selected":     ["BITCOIN", "BITCOIN", "Crypto Transfer"],                   # 1/0 o True/False
            "Processor":    ["BTC_CAMS_ORION", "BTC_CAMS_ORION", "CRYPTO_CAMS_ORION"],
            "Type":         ["Reup Deposit", "Reup Deposit", "Reup Deposit"],
            "Status":       ["Pending", "Pending", "Pending"],
            "DateTrans":    ["2025-01-01", "2025-01-02", "2025-01-03"],   # 'YYYY-MM-DD'
            "Currency":     ["BTC", "BTC", "LTC"],
            "Address":      ["bc1.....", "bc1.....", "bc1....."]
        })
        # ☝️ Reemplaza o amplía estas listas con tus propios ejemplos
        return ejemplo

    # ---------- Estado del archivo subido ----------
    uploaded_df = reactive.Value(None)
    result_df = reactive.Value(None)

    @reactive.Effect
    def _read_file():
        f = input.file_upload()
        if not f:
            uploaded_df.set(None)
            result_df.set(None)
            return
        item = f[0] if isinstance(f, list) else f
        path = item.get("datapath")
        name = (item.get("name") or "").lower()
        if not path:
            uploaded_df.set(None)
            result_df.set(None)
            return
        if name.endswith((".xlsx", ".xls")):
            df = pd.read_excel(path)
        elif name.endswith(".csv"):
            df = pd.read_csv(path)
        else:
            try:
                df = pd.read_excel(path)
            except Exception:
                df = pd.read_csv(path)
        uploaded_df.set(df)
        result_df.set(None)

    @reactive.effect
    @reactive.event(input.run_process)
    def _run_processing():
        df = uploaded_df.get()
        if df is None:
            result_df.set(None)
            return
        out = process_confirmations(df, n_jobs="auto", progress=False)
        result_df.set(out if out is not None else pd.DataFrame())

    @output
    @render.table
    def preview_table():
        df = uploaded_df.get()
        if df is not None:
            return previsual(df)

    @output
    @render.table
    def result_table():
        df = result_df.get()
        if df is not None and not df.empty:
            return df.head(200)

    @output
    @render.download(
        filename=lambda: "resultado_preprocesado.xlsx",
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    )
    def download_data():
        df = result_df.get()
        if df is None:
            data = to_excel_bytes(pd.DataFrame(), "Preprocesado")
        else:
            data = to_excel_bytes(df, "Preprocesado")
        yield data  # <- CHUNK de bytes para Starlette (no str, no int)

app = App(app_ui, server)

if __name__ == "__main__":
    from shiny import run_app
    run_app(app, host="127.0.0.1", port=8000)
