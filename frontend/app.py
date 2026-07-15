import streamlit as st
import pandas as pd
import altair as alt
import requests
import socket
import time

BACKEND_LOCAL = "http://backend:8000"

st.set_page_config(page_title="Balance Overwatch", page_icon="🎮", layout="wide")

# CSS Reducido: El fondo de la barra ahora lo maneja config.toml de forma nativa
st.markdown("""
    <style>
    /* 1. Área principal: fondo blanco forzado */
    .stApp {
        background-color: #FFFFFF !important;
    }

    /* 2. Textos principales oscuros */
    .main .stMarkdownContainer p, .main h1, .main h2, .main h3, .main h4, .main h5, .main h6, .main span {
        color: #1A1A1A !important;
    }

    /* Arreglo para las pestañas (Tabs) */
    button[data-baseweb="tab"] p {
        color: #1A1A1A !important;
        font-weight: 600 !important;
    }

    /* 3. Header transparente */
    header[data-testid="stHeader"] {
        background-color: transparent !important;
    }

    /* 4. Sidebar: Textos oscuros (El fondo naranja ahora lo da config.toml) */
    section[data-testid="stSidebar"] * {
        color: #1A1A1A !important;
    }
    section[data-testid="stSidebar"] hr {
        border-color: #43484C !important;
        opacity: 0.35;
    }
    
    /* 5. ARREGLO DE LAS CASILLAS (Para que no se pinten del naranja del sidebar) */
    div[data-baseweb="select"] > div,
    input[type="text"] {
        background-color: #FFFFFF !important;
        color: #1A1A1A !important;
        border: 1px solid #43484C !important;
        border-radius: 4px !important;
    }
    
    ul[data-baseweb="menu"] {
        background-color: #FFFFFF !important;
    }
    ul[data-baseweb="menu"] li * {
        color: #1A1A1A !important;
    }

    /* 6. Botones: gris carbón */
    .stButton button {
        background-color: #43484C !important;
        border: none !important;
    }
    .stButton button * {
        color: #FFFFFF !important;
    }
    .stButton button:hover {
        background-color: #2B2E31 !important;
    }

    h1 { font-weight: 800; letter-spacing: -0.5px; }
    </style>
""", unsafe_allow_html=True)

# ==========================================
# BARRA LATERAL (CON SISTEMA SMART)
# ==========================================
st.sidebar.title("Configuración")

opcion_volumen = st.sidebar.selectbox("Volumen del Data Lake:", [5, 10, 15, 20, 25, "Todos"])

# --- LÓGICA DE RECOMENDACIÓN AUTOMÁTICA ---
texto_volumen = "Todos" if opcion_volumen == "Todos" else f"{opcion_volumen}M"

if opcion_volumen in [5, 10]:
    motor_sugerido = "Pandas"
    motivo = "Ideal para cargas ligeras y estándar."
elif opcion_volumen in [15, 20]:
    motor_sugerido = "Polars"
    motivo = "Procesamiento multihilo ultrarrápido."
else:
    motor_sugerido = "Dask"
    motivo = "Computación distribuida para cargas masivas."

st.sidebar.info(f" **Recomendación :**\nPara {texto_volumen} de registros, el sistema sugiere **{motor_sugerido}**. {motivo}")

# --- NODO GPU REMOTO ---
st.sidebar.markdown("---")
usar_gpu = st.sidebar.checkbox("Conectar Nodo GPU Remoto", value=False)
ip_tailscale = st.sidebar.text_input(
    "IP Tailscale:", value="100.X.X.X",
    disabled=not usar_gpu,
    help="IP Tailscale de la PC con la GPU, donde corre el contenedor RAPIDS en el puerto 8888."
)
gpu_lista = usar_gpu and ip_tailscale and ip_tailscale != "100.X.X.X"

# Botón de prueba de conexión dinámico
if gpu_lista:
    if st.sidebar.button("🔌 Probar Conexión"):
        with st.spinner("Haciendo ping al nodo..."):
            try:
                inicio = time.time()
                # Intenta establecer una conexión TCP rápida al puerto de RAPIDS
                socket.create_connection((ip_tailscale, 8888), timeout=3)
                ping_ms = int((time.time() - inicio) * 1000)
                st.sidebar.success(f"✅ Conexión estable. Ping: **{ping_ms} ms**")
            except Exception:
                st.sidebar.error("❌ Sin respuesta. Verifica la IP o si el contenedor remoto está encendido.")

if usar_gpu and not gpu_lista:
    st.sidebar.warning("⚠️ Ingresá la IP Tailscale real del nodo GPU para poder usar cuDF/CuPy.")

st.sidebar.markdown("---")

# --- SELECTOR DE MOTOR ---
opciones_motor_base = [f"Automático ({motor_sugerido})", "Todos los métodos (Benchmark)", "Pandas", "Polars", "Dask"]
if gpu_lista:
    opciones_motor_base += ["cuDF", "CuPy"]

opcion_motor = st.sidebar.selectbox("Motor de Procesamiento:", opciones_motor_base)

iniciar = st.sidebar.button("▶️ Ejecutar Análisis")

# ==========================================
# ACTUALIZACIÓN DE DATOS DESDE BLIZZARD (META ACTUAL)
# ==========================================
st.sidebar.markdown("---")
with st.sidebar.expander("🔄 Actualizar Meta desde Blizzard"):
    st.caption(
        "Scrapea el pick rate / win rate actuales de la página pública de Blizzard "
        "y regenera los 5 datasets sintéticos (5M-25M) calibrados contra esos valores. "
        "Puede tardar varios minutos."
    )
    actualizar = st.button("🌐 Actualizar con datos actuales")

if actualizar:
    try:
        with st.spinner("Paso 1/3 — Extrayendo pick rate / win rate actuales desde Blizzard..."):
            res_scrap = requests.post(f"{BACKEND_LOCAL}/pipeline/scrapear", timeout=120)
        if res_scrap.status_code != 200:
            st.sidebar.error(f"Falló el scraping: {res_scrap.json().get('detail', res_scrap.text)}")
        else:
            data_scrap = res_scrap.json()
            st.sidebar.success(f" {data_scrap['heroes_encontrados']} héroes extraídos de Blizzard.")

            with st.spinner("Paso 2/3 — Generando datasets sintéticos (5M-25M)... esto puede tardar varios minutos."):
                res_gen = requests.post(f"{BACKEND_LOCAL}/pipeline/generar", timeout=1800)
            if res_gen.status_code != 200:
                st.sidebar.error(f"Falló la generación: {res_gen.json().get('detail', res_gen.text)}")
            else:
                data_gen = res_gen.json()
                st.sidebar.success(f" Datasets generados: {data_gen['volumenes_millones']}M registros.")

                with st.spinner("Paso 3/3 — Validando fiabilidad estadística..."):
                    res_val = requests.post(f"{BACKEND_LOCAL}/pipeline/validar", timeout=120)
                if res_val.status_code != 200:
                    st.sidebar.error(f"Falló la validación: {res_val.json().get('detail', res_val.text)}")
                else:
                    data_val = res_val.json()
                    if data_val['aprobado']:
                        st.sidebar.success(
                            f" Datos actualizados y validados. Error promedio win rate: "
                            f"{data_val['error_promedio_win_rate']:.6f}"
                        )
                    else:
                        st.sidebar.warning(
                            f" Datos generados, pero el error promedio de win rate "
                            f"({data_val['error_promedio_win_rate']:.6f}) supera el umbral de 0.01. "
                            "Revisá el generador."
                        )
                    with st.sidebar.expander("Ver detalle de validación por héroe"):
                        st.dataframe(pd.DataFrame(data_val['detalle']), hide_index=True, width="stretch")
    except requests.exceptions.Timeout:
        st.sidebar.error("⏱ Tiempo de espera agotado. El proceso puede seguir corriendo en el backend, revisá los logs del contenedor.")
    except Exception as e:
        st.sidebar.error(f"Fallo de conexión con el backend: {e}")

# Memoria para el historial
if 'historial_bench' not in st.session_state:
    st.session_state.historial_bench = []

# Estado persistente de la corrida actual (sobrevive entre reruns/fragmentos)
for clave, valor_inicial in [
    ("jobs_pendientes", []), ("jobs_completados", []), ("jobs_con_error", []),
    ("corrida_renderizada", False), ("resultados_ui_guardado", None),
]:
    if clave not in st.session_state:
        st.session_state[clave] = valor_inicial

st.title("Meta de Héroes Overwatch")
tab1, tab2 = st.tabs(["Análisis de datos", " Rendimiento Infraestructura"])

# -----------------------------------------------------------
# PESTAÑA 1: LÓGICA DE NEGOCIO
# -----------------------------------------------------------
with tab1:
    st.markdown("Identificación de anomalías en el meta")

    if iniciar:
        if opcion_motor.startswith("Automático"):
            motores_a_ejecutar = [motor_sugerido]
        elif opcion_motor == "Todos los métodos (Benchmark)":
            motores_a_ejecutar = ["Pandas", "Polars", "Dask"]
        else:
            motores_a_ejecutar = [opcion_motor]

        volumetrias = [5, 10, 15, 20, 25] if opcion_volumen == "Todos" else [int(opcion_volumen)]

        # Encolamos TODOS los trabajos de una: cada POST responde al instante
        # con un job_id, sin esperar a que termine el cómputo (eso corre en
        # segundo plano en el backend).
        jobs_nuevos = []
        for m in volumetrias:
            for motor in motores_a_ejecutar:
                url_encolar = f"{BACKEND_LOCAL}/procesar/{motor}/{m}"
                if motor in ("cuDF", "CuPy"):
                    url_encolar += f"?gpu_ip={ip_tailscale}"
                try:
                    resp = requests.post(url_encolar, timeout=15)
                    if resp.status_code == 200:
                        jobs_nuevos.append({"job_id": resp.json()["job_id"], "motor": motor, "volumen": m})
                    else:
                        st.error(f"No se pudo encolar {motor} ({m}M): {resp.json().get('detail', resp.text)}")
                except Exception as e:
                    st.error(f"Fallo de conexión al encolar {motor} ({m}M): {e}")

        # Reiniciamos el estado de esta corrida puntual
        st.session_state.jobs_pendientes = jobs_nuevos
        st.session_state.jobs_completados = []
        st.session_state.jobs_con_error = []
        st.session_state.corrida_renderizada = False

    # --------------------------------------------------------
    # Fragmento auto-refrescante: se re-ejecuta SOLO él cada 1s,
    # sin bloquear el resto de la página ni al navegador con un
    # único script corriendo de punta a punta.
    # --------------------------------------------------------
    @st.fragment(run_every=2)
    def monitor_y_resultados():
        pendientes = st.session_state.jobs_pendientes

        if pendientes:
            aun_pendientes = []
            for job in pendientes:
                try:
                    resp_estado = requests.get(f"{BACKEND_LOCAL}/estado/{job['job_id']}", timeout=15)
                    trabajo = resp_estado.json()
                except Exception as e:
                    st.session_state.jobs_con_error.append({**job, "error": f"Fallo de conexión: {e}"})
                    continue

                if trabajo["status"] == "completado":
                    st.session_state.jobs_completados.append({**job, "resultado": trabajo["resultado"]})
                elif trabajo["status"] == "error":
                    st.session_state.jobs_con_error.append({**job, "error": trabajo["error"]})
                else:
                    aun_pendientes.append(job)

            st.session_state.jobs_pendientes = aun_pendientes

        completados = st.session_state.jobs_completados
        con_error = st.session_state.jobs_con_error
        pendientes_ahora = st.session_state.jobs_pendientes
        total = len(completados) + len(con_error) + len(pendientes_ahora)

        if total == 0:
            return  # nunca se ejecutó nada todavía

        hechos = len(completados) + len(con_error)
        st.progress(hechos / total)

        if pendientes_ahora:
            nombres = ", ".join(f"{j['motor']} {j['volumen']}M" for j in pendientes_ahora)
            st.caption(f"Procesando: {nombres}")
            return  # el fragmento se vuelve a ejecutar solo en 1s, nada más se bloquea

        # A esta altura ya terminaron todos los trabajos de la corrida
        for j in con_error:
            st.error(f"Error procesando con {j['motor']} ({j['volumen']}M): {j['error']}")

        if completados and not st.session_state.corrida_renderizada:
            tiempos_corrida = []
            for j in completados:
                data = j["resultado"]
                tiempo = data['tiempo_segundos']
                throughput = round(j['volumen'] / tiempo, 2) if tiempo > 0 else 0
                st.session_state.historial_bench.append({
                    "Motor": j['motor'], "Volumen (M)": j['volumen'],
                    "Tiempo (s)": round(tiempo, 4), "Throughput (M registros/s)": throughput
                })
                tiempos_corrida.append({
                    "Motor": j['motor'], "Volumen": j['volumen'],
                    "Tiempo (s)": round(tiempo, 4), "Throughput (M registros/s)": throughput
                })
            st.session_state.ultima_corrida = tiempos_corrida
            st.session_state.resultados_ui_guardado = pd.DataFrame(completados[-1]["resultado"]["datos"])
            st.session_state.corrida_renderizada = True
            st.rerun()

        if completados:
            st.success("Orquestación finalizada.")
            resultados_ui = st.session_state.resultados_ui_guardado
            if resultados_ui is not None:
                st.markdown("---")
                resultados_ui['alerta'] = (resultados_ui['pick_rate'] > 10.0) & (resultados_ui['win_rate'] >= 50.0)
                rotos = resultados_ui[resultados_ui['alerta']].sort_values(by='win_rate', ascending=False)

                if not rotos.empty:
                    st.error("**Los siguientes personajes requieren revisión urgente**")
                    st.dataframe(
                        rotos[['heroe', 'pick_rate', 'win_rate']],
                        column_config={
                            "heroe": st.column_config.TextColumn("HÉROE ROTO", width="medium"),
                            "pick_rate": st.column_config.NumberColumn("PICK RATE (%)", format="%.2f"),
                            "win_rate": st.column_config.NumberColumn("WIN RATE (%)", format="%.2f")
                        }, hide_index=True, width="stretch"
                    )
                else:
                    st.info("El meta actual parece estable. No hay héroes sobrepasando los límites estadísticos de alerta.")

                st.markdown("### Tabla Completa del Meta")
                st.dataframe(
                    resultados_ui[['heroe', 'pick_rate', 'win_rate']].sort_values(by='pick_rate', ascending=False),
                    column_config={
                        "heroe": "HÉROE",
                        "pick_rate": st.column_config.ProgressColumn("PICK RATE (%)", format="%.1f", min_value=0, max_value=20),
                        "win_rate": st.column_config.ProgressColumn("WIN RATE (%)", format="%.1f", min_value=0, max_value=100)
                    }, hide_index=True, width="stretch"
                )

    monitor_y_resultados()

    if (not iniciar and not st.session_state.jobs_pendientes
            and not st.session_state.jobs_completados and not st.session_state.jobs_con_error):
        st.info("Configurá los parámetros en la barra lateral y presioná **Ejecutar Análisis**.")

# -----------------------------------------------------------
# PESTAÑA 2: GRÁFICOS DE INFRAESTRUCTURA
# -----------------------------------------------------------
with tab2:
    st.markdown("Monitor de rendimiento de la arquitectura de microservicios.")

    ultima_corrida = st.session_state.get('ultima_corrida', [])

    if ultima_corrida:
        df_ultima = pd.DataFrame(ultima_corrida)

        # --- TABLA DE TIEMPO CON MEDIDAS ---
        st.markdown("### Tiempo de Ejecución")
        df_tiempo = df_ultima.pivot(index='Volumen', columns='Motor', values='Tiempo (s)').reset_index()
        
        # Configuración dinámica para agregar "s" y "M"
        config_tiempo = {"Volumen": st.column_config.NumberColumn("Volumen", format="%d M")}
        for col in df_tiempo.columns[1:]:
            config_tiempo[col] = st.column_config.NumberColumn(f"{col} (Segundos)", format="%.4f s")
            
        st.dataframe(df_tiempo, column_config=config_tiempo, hide_index=True, width="stretch")

        # --- TABLA DE THROUGHPUT CON MEDIDAS ---
        st.markdown("###  Throughput - (Millones de registros/segundo)")
        df_tp = df_ultima.pivot(index='Volumen', columns='Motor', values='Throughput (M registros/s)').reset_index()
        
        # Configuración dinámica para agregar "M reg/s" y "M"
        config_tp = {"Volumen": st.column_config.NumberColumn("Volumen", format="%d M")}
        for col in df_tp.columns[1:]:
            config_tp[col] = st.column_config.NumberColumn(f"{col} (M reg/s)", format="%.2f")
            
        st.dataframe(df_tp, column_config=config_tp, hide_index=True, width="stretch")

    st.markdown("---")

    if len(st.session_state.historial_bench) > 0:
        df_bench = pd.DataFrame(st.session_state.historial_bench)
        df_bench = df_bench.drop_duplicates(subset=['Motor', 'Volumen (M)'], keep='last')

        if df_bench['Volumen (M)'].nunique() >= 2:
            st.markdown("### Tiempo de Ejecución vs. Volumen de Datos")
            chart = (
                alt.Chart(df_bench)
                .mark_line(point=True)
                .encode(
                    x=alt.X('Volumen (M):Q', title='Volumen de Datos (Millones de registros)',
                            scale=alt.Scale(domain=[df_bench['Volumen (M)'].min(), df_bench['Volumen (M)'].max()])),
                    y=alt.Y('Tiempo (s):Q', title='Tiempo de Ejecución (segundos)'),
                    color=alt.Color('Motor:N', title='Motor de Procesamiento'),
                    tooltip=['Motor', 'Volumen (M)', 'Tiempo (s)']
                )
                .properties(height=400)
                .interactive()
            )
            st.altair_chart(chart, use_container_width=True)
            st.caption(
                "Cada línea es un motor de procesamiento distinto. Cuanto más abajo, más rápido resolvió "
                "ese volumen de datos."
            )

            st.markdown("### Throughput vs. Volumen de Datos")
            chart_throughput = (
                alt.Chart(df_bench)
                .mark_line(point=True)
                .encode(
                    x=alt.X('Volumen (M):Q', title='Volumen de Datos (Millones de registros)',
                            scale=alt.Scale(domain=[df_bench['Volumen (M)'].min(), df_bench['Volumen (M)'].max()])),
                    y=alt.Y('Throughput (M registros/s):Q', title='Throughput (Millones de registros/segundo)'),
                    color=alt.Color('Motor:N', title='Motor de Procesamiento'),
                    tooltip=['Motor', 'Volumen (M)', 'Throughput (M registros/s)']
                )
                .properties(height=400)
                .interactive()
            )
            st.altair_chart(chart_throughput, use_container_width=True)
            st.caption(
                "Acá más arriba es mejor: cuántos millones de registros procesa cada motor por segundo."
            )
        else:
            st.caption("Procesa al menos dos volúmenes de datos distintos para trazar la curva de rendimiento.")
    else:
        st.warning("No hay datos de infraestructura registrados aún. Ejecutá un análisis en la Pestaña 1.")