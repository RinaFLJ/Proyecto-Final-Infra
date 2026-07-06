import streamlit as st
import pandas as pd
import polars as pl
import dask.dataframe as dd
import numpy as np
import time
import os
import gc
import requests

# ==========================================
# CONFIGURACIÓN DE LA PÁGINA
# ==========================================
st.set_page_config(page_title="Plataforma Analítica | Infraestructura", page_icon="🚀", layout="wide")

# ==========================================
# PANEL LATERAL (CONTROLES GLOBALES)
# ==========================================
st.sidebar.image("https://upload.wikimedia.org/wikipedia/commons/thumb/c/c3/Python-logo-notext.svg/1200px-Python-logo-notext.svg.png", width=50)
st.sidebar.header("⚙️ Parámetros de Ejecución")
opcion_volumen = st.sidebar.selectbox(
    "Selecciona el volumen a procesar (Pestaña 1):", 
    ["Curva Completa (5M a 25M)", 5, 10, 15, 20, 25],
    index=0
)

st.sidebar.markdown("---")
st.sidebar.header("🔌 Conexión a Cluster GPU")
usar_gpu = st.sidebar.checkbox("Habilitar RTX 3050 (Vía Tailscale)", value=False)
ip_tailscale = st.sidebar.text_input("IP del PC Servidor:", value="100.X.X.X")

st.sidebar.markdown("---")
iniciar = st.sidebar.button("▶️ Ejecutar Benchmark Global", use_container_width=True)

# ==========================================
# ESTRUCTURA PRINCIPAL DE LA PLATAFORMA
# ==========================================
st.title("🚀 Plataforma Analítica: Infraestructura y Datos")
tab1, tab2 = st.tabs(["🚀 Benchmark Arquitectónico (ETL)", "🛡️ Verificación de Fidelidad (Blizzard UI)"])

# -----------------------------------------------------------
# PESTAÑA 1: BENCHMARK ARQUITECTÓNICO ETL
# -----------------------------------------------------------
with tab1:
    st.markdown("""
    **Evaluación Semestral de Cuellos de Botella y Paralelización**
    Esta pestaña ejecuta transformaciones complejas de series de tiempo, manipulación de cadenas de texto de alta cardinalidad y cálculo aritmético masivo.
    Se contrasta el rendimiento de arquitecturas locales Single-Core, Multi-Core, Out-of-Core y aceleración distribuida por Hardware.
    """)

    if iniciar:
        if opcion_volumen == "Curva Completa (5M a 25M)":
            volumetrias = [5, 10, 15, 20, 25]
        else:
            volumetrias = [int(opcion_volumen)]

        resultados = []
        progreso_texto = st.empty()
        barra_progreso = st.progress(0)

        for i, millones in enumerate(volumetrias):
            archivo = f'datasets_benchmark/telemetria_{millones}M.parquet'
            progreso_texto.markdown(f"### 🔄 Evaluando Round: {millones} Millones de registros...")
            
            if not os.path.exists(archivo):
                st.error(f"⚠️ Archivo no encontrado localmente: {archivo}")
                continue
                
            # --- 1. PANDAS ---
            with st.spinner(f"[{millones}M] ⏳ Pandas (1 Hilo) procesando..."):
                df_pandas = pd.read_parquet(archivo)
                inicio_pandas = time.time()
                
                df_pandas['año'] = df_pandas['fecha_partida'].dt.year
                df_pandas['mes'] = df_pandas['fecha_partida'].dt.month
                df_pandas['clave_analisis'] = df_pandas['region'] + '-' + df_pandas['heroe']
                df_pandas['indice_impacto'] = (
                    (df_pandas['danio_infligido'] + (df_pandas['sanacion_realizada'] * 1.5)) / 
                    np.sqrt(df_pandas['tiempo_objetivo_segundos'] + 1)
                ) * df_pandas['victoria']

                resultado_pandas = df_pandas.groupby(['clave_analisis', 'año', 'mes']).agg(impacto_promedio=('indice_impacto', 'mean')).reset_index()
                
                tiempo_pandas = time.time() - inicio_pandas
                del df_pandas, resultado_pandas
                gc.collect()

            # --- 2. POLARS ---
            with st.spinner(f"[{millones}M] ⏳ Polars (Multi-Hilo) procesando..."):
                df_polars = pl.read_parquet(archivo) 
                inicio_polars = time.time()
                
                resultado_polars = (
                    df_polars.lazy() 
                    .with_columns(
                        pl.col('fecha_partida').dt.year().alias('año'),
                        pl.col('fecha_partida').dt.month().alias('mes'),
                        (pl.col('region') + '-' + pl.col('heroe')).alias('clave_analisis'),
                        (((pl.col('danio_infligido') + (pl.col('sanacion_realizada') * 1.5)) / 
                        (pl.col('tiempo_objetivo_segundos') + 1).sqrt()) * pl.col('victoria')).alias('indice_impacto')
                    )
                    .group_by(['clave_analisis', 'año', 'mes'])
                    .agg(pl.col('indice_impacto').mean().alias('impacto_promedio'))
                    .collect()
                )
                
                tiempo_polars = time.time() - inicio_polars
                del df_polars, resultado_polars
                gc.collect()

            # --- 3. DASK ---
            with st.spinner(f"[{millones}M] ⏳ Dask (Out-of-Core) procesando..."):
                df_dask = dd.read_parquet(archivo)
                inicio_dask = time.time()
                
                # Grafo de tareas diferido
                df_dask['año'] = df_dask['fecha_partida'].dt.year
                df_dask['mes'] = df_dask['fecha_partida'].dt.month
                df_dask['clave_analisis'] = df_dask['region'] + '-' + df_dask['heroe']
                df_dask['indice_impacto'] = (
                    (df_dask['danio_infligido'] + (df_dask['sanacion_realizada'] * 1.5)) / 
                    np.sqrt(df_dask['tiempo_objetivo_segundos'] + 1)
                ) * df_dask['victoria']

                resultado_dask = df_dask.groupby(['clave_analisis', 'año', 'mes']).indice_impacto.mean().compute().reset_index()
                
                tiempo_dask = time.time() - inicio_dask
                del df_dask, resultado_dask
                gc.collect()

            # --- 4. CLUSTER GPU REMOTO (CUDF) ---
            tiempo_gpu = None
            if usar_gpu:
                with st.spinner(f"[{millones}M] 🚀 Solicitando cómputo remoto a la RTX 3050..."):
                    try:
                        url = f"http://{ip_tailscale}:8000/procesar_gpu/{millones}"
                        respuesta = requests.get(url, timeout=45)
                        datos_json = respuesta.json()
                        
                        if "estado" in datos_json and datos_json["estado"] == "exito":
                            tiempo_gpu = datos_json["tiempo_gpu_segundos"]
                        else:
                            st.error(f"Error en nodo remoto: {datos_json.get('error')}")
                    except Exception as e:
                        st.error(f"Fallo de conexión en capa de red (Tailscale): Servidor inaccesible. ({e})")

            # Construcción de fila analítica
            round_actual = {
                "Volumen (M)": millones,
                "Pandas (s)": round(tiempo_pandas, 4),
                "Polars (s)": round(tiempo_polars, 4),
                "Dask (s)": round(tiempo_dask, 4)
            }
            if tiempo_gpu is not None:
                round_actual["cuDF (GPU s)"] = round(tiempo_gpu, 4)
                
            resultados.append(round_actual)
            barra_progreso.progress((i + 1) / len(volumetrias))

        progreso_texto.success("✅ ¡Fase del Benchmark completada exitosamente!")

        # Despliegue de métricas integradas
        if resultados:
            df_resultados = pd.DataFrame(resultados)
            st.markdown("---")
            st.subheader("📈 Resultados Arquitectónicos de Escalabilidad")
            
            if len(resultados) > 1:
                columnas = ["Pandas (s)", "Polars (s)", "Dask (s)"]
                colores = ["#FF4B4B", "#00C896", "#3B82F6"]
                
                if "cuDF (GPU s)" in df_resultados.columns:
                    columnas.append("cuDF (GPU s)")
                    colores.append("#A855F7")
                    
                st.markdown("##### Curva de Degradación de Rendimiento")
                st.line_chart(df_resultados.set_index("Volumen (M)")[columnas], color=colores) 
                
                st.markdown("##### Tabla Analítica de Tiempos")
                st.dataframe(df_resultados, use_container_width=True)
                
                # Exportación de datos para el informe
                csv = df_resultados.to_csv(index=False).encode('utf-8')
                st.download_button(
                    label="📥 Descargar Reporte en CSV",
                    data=csv,
                    file_name='benchmark_global_infraestructura.csv',
                    mime='text/csv',
                )
            else:
                st.dataframe(df_resultados, use_container_width=True)

# -----------------------------------------------------------
# PESTAÑA 2: VERIFICACIÓN DE FIDELIDAD (BLIZZARD UI)
# -----------------------------------------------------------
with tab2:
    st.markdown("### 🛡️ Información del juego: Estadísticas Globales")
    st.markdown("Evalúa la veracidad estadística del dataset simulado cargando la interfaz gráfica a demanda utilizando distintos motores de consultas OLAP.")
    
    # Filtros cosméticos para replicar fielmente el diseño original
    col_f1, col_f2, col_f3, col_f4, col_f5 = st.columns(5)
    col_f1.selectbox("FUNCIÓN", ["TODAS LAS FUNCIONES", "TANQUE", "DAÑO", "APOYO"])
    col_f2.selectbox("COMANDO", ["RATÓN Y TECLADO", "MANDO"])
    col_f3.selectbox("MODO DE JUEGO", ["PARTIDA RÁPIDA - COLA POR FUNCIÓN", "COMPETITIVO"])
    col_f4.selectbox("MAPA", ["TODOS LOS MAPAS"])
    col_f5.selectbox("REGIÓN", ["AMÉRICA", "EUROPA", "ASIA"])
    
    st.markdown("---")
    st.markdown("#### ⚙️ Motor de Consulta e Inyección Web")
    st.caption("Los porcentajes se calcularán en tiempo real analizando el archivo base de 5 Millones de registros:")

    # Botones de ejecución on-demand
    col_btn1, col_btn2, col_btn3 = st.columns(3)
    
    motor_seleccionado = None
    if col_btn1.button("🧡 Cargar UI con Pandas (Single-Core)", use_container_width=True): motor_seleccionado = "Pandas"
    if col_btn2.button("🦀 Cargar UI con Polars (Multi-Thread)", use_container_width=True): motor_seleccionado = "Polars"
    if col_btn3.button("📦 Cargar UI con Dask (Graph-Distributed)", use_container_width=True): motor_seleccionado = "Dask"

    archivo_base = 'datasets_benchmark/telemetria_5M.parquet'
    
    if motor_seleccionado:
        if not os.path.exists(archivo_base):
            st.error("⚠️ Error de persistencia: Se requiere el archivo 'telemetria_5M.parquet' en el directorio correcto.")
        else:
            estadisticas = None
            tiempo_ui = 0
            
            with st.spinner(f"Calculando agregaciones vectoriales vía {motor_seleccionado}..."):
                inicio_ui = time.time()
                
                # --- PROCESAMIENTO PANDAS ---
                if motor_seleccionado == "Pandas":
                    df = pd.read_parquet(archivo_base)
                    total_partidas = len(df)
                    estadisticas = df.groupby('heroe').agg(
                        apariciones=('heroe', 'count'),
                        victorias_prom=('victoria', 'mean')
                    ).reset_index()
                    estadisticas['TASA DE SELECCIÓN'] = (estadisticas['apariciones'] / total_partidas) * 100
                    estadisticas['PORCENTAJE DE VICTORIAS'] = estadisticas['victorias_prom'] * 100
                    estadisticas = estadisticas[['heroe', 'TASA DE SELECCIÓN', 'PORCENTAJE DE VICTORIAS']].sort_values('TASA DE SELECCIÓN', ascending=False)
                    del df
                    gc.collect()

                # --- PROCESAMIENTO POLARS ---
                elif motor_seleccionado == "Polars":
                    df = pl.read_parquet(archivo_base)
                    total_partidas = df.height
                    estadisticas = df.group_by("heroe").agg(
                        (pl.col("heroe").count() / total_partidas * 100).alias("TASA DE SELECCIÓN"),
                        (pl.col("victoria").mean() * 100).alias("PORCENTAJE DE VICTORIAS")
                    ).sort("TASA DE SELECCIÓN", descending=True).to_pandas()
                    del df
                    gc.collect()

                # --- PROCESAMIENTO DASK ---
                elif motor_seleccionado == "Dask":
                    df = dd.read_parquet(archivo_base)
                    total_partidas = df.shape[0].compute() 
                    df_computed = df.groupby('heroe').agg({'victoria': ['count', 'mean']}).compute()
                    df_computed.columns = ['apariciones', 'victorias_prom']
                    df_computed = df_computed.reset_index()
                    df_computed['TASA DE SELECCIÓN'] = (df_computed['apariciones'] / total_partidas) * 100
                    df_computed['PORCENTAJE DE VICTORIAS'] = df_computed['victorias_prom'] * 100
                    estadisticas = df_computed[['heroe', 'TASA DE SELECCIÓN', 'PORCENTAJE DE VICTORIAS']].sort_values('TASA DE SELECCIÓN', ascending=False)
                    del df
                    gc.collect()

                tiempo_ui = time.time() - inicio_ui

            # Renderizado de la UI estilo Blizzard
            st.success(f"🚀 Interfaz web inyectada exitosamente. El backend respondió en **{tiempo_ui:.4f} segundos**.")
            
            st.dataframe(
                estadisticas,
                column_config={
                    "heroe": st.column_config.TextColumn("HÉROE", width="medium"),
                    "TASA DE SELECCIÓN": st.column_config.ProgressColumn(
                        "TASA DE SELECCIÓN", 
                        help="Tasa de pick calculada en tiempo real",
                        format="%.1f %%", 
                        min_value=0, 
                        max_value=25
                    ),
                    "PORCENTAJE DE VICTORIAS": st.column_config.ProgressColumn(
                        "PORCENTAJE DE VICTORIAS", 
                        help="Porcentaje de win rate calculado en tiempo real",
                        format="%.1f %%", 
                        min_value=0, 
                        max_value=100
                    )
                },
                hide_index=True,
                use_container_width=True,
                height=600
            )