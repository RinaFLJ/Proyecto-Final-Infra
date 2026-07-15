import os
import gc
import json
import pandas as pd
import numpy as np
from playwright.sync_api import sync_playwright

RUTA_LIMITES = "limites_heroes_reales.parquet"
CARPETA_DATASETS = "datasets_benchmark"
VOLUMETRIAS = [5_000_000, 10_000_000, 15_000_000, 20_000_000, 25_000_000]
REGIONES = ['US-West', 'US-East', 'SA-Brazil', 'EU-West', 'KR-Seoul']
URL_BLIZZARD = "https://overwatch.blizzard.com/es-es/rates/?input=PC&map=all-maps&region=Americas&role=All&rq=0&tier=All"


def scrapear_blizzard() -> dict:
    """Extrae pick rate / win rate actuales de la página pública de Blizzard
    y los guarda como semilla real para calibrar los datasets sintéticos."""
    with sync_playwright() as p:
        # headless=True es obligatorio dentro de Docker (no hay display).
        browser = p.chromium.launch(
            headless=True,
            args=["--no-sandbox", "--disable-dev-shm-usage"],
        )
        page = browser.new_page()
        page.goto(URL_BLIZZARD, wait_until="domcontentloaded", timeout=60000)
        page.wait_for_selector('[id$="-pickrate-value"]', timeout=30000)

        datos_extraidos = page.evaluate("""
            () => {
                const pickRates = Array.from(document.querySelectorAll('[id$="-pickrate-value"]'));
                const winRates = Array.from(document.querySelectorAll('[id$="-winrate-value"]'));
                return pickRates.map((node, index) => {
                    let heroRaw = node.id.replace('-pickrate-value', '');
                    let heroName = heroRaw.charAt(0).toUpperCase() + heroRaw.slice(1);
                    return {
                        heroe: heroName,
                        pick_rate: node.innerText.trim(),
                        win_rate: winRates[index] ? winRates[index].innerText.trim() : null
                    };
                });
            }
        """)
        browser.close()

    df_heroes = pd.DataFrame(datos_extraidos)
    if df_heroes.empty:
        raise RuntimeError("Blizzard no devolvió datos. Puede que haya cambiado el HTML de la página o esté bloqueando el scraping.")

    for col in ['win_rate', 'pick_rate']:
        df_heroes[col] = (
            df_heroes[col]
            .str.replace('%', '', regex=False)
            .str.replace('\xa0', '', regex=False)
            .str.replace(',', '.', regex=False)
            .astype(float) / 100
        )

    df_heroes.to_parquet(RUTA_LIMITES, engine='pyarrow')

    return {
        "heroes_encontrados": len(df_heroes),
        "archivo": RUTA_LIMITES,
    }


def generar_datasets() -> dict:
    """Genera los 5 datasets sintéticos (5M-25M) calibrados contra la
    última semilla real scrapeada de Blizzard."""
    os.makedirs(CARPETA_DATASETS, exist_ok=True)

    if not os.path.exists(RUTA_LIMITES):
        raise FileNotFoundError(f"No existe '{RUTA_LIMITES}'. Corré el scraping primero.")

    df_seed = pd.read_parquet(RUTA_LIMITES)
    archivos_generados = []

    for num_registros in VOLUMETRIAS:
        millones = num_registros // 1_000_000
        nombre_archivo = f"{CARPETA_DATASETS}/telemetria_{millones}M.parquet"

        indices = np.random.choice(
            len(df_seed), size=num_registros,
            p=df_seed['pick_rate'] / df_seed['pick_rate'].sum()
        )
        probabilidades_victoria = df_seed.iloc[indices]['win_rate'].values

        df_final = pd.DataFrame({
            'jugador_id': np.random.randint(1000000, 9999999, num_registros, dtype=np.int32),
            'heroe': df_seed.iloc[indices]['heroe'].values,
            'region': np.random.choice(REGIONES, num_registros),
            'victoria': (np.random.rand(num_registros) < probabilidades_victoria).astype(np.int8),
            'danio_infligido': np.random.randint(5000, 25000, num_registros, dtype=np.int32),
            'sanacion_realizada': np.random.randint(0, 15000, num_registros, dtype=np.int32),
            'tiempo_objetivo_segundos': np.random.randint(0, 300, num_registros, dtype=np.int16),
            'fecha_partida': np.datetime64('2022-10-04') + np.random.randint(0, 1350, num_registros).astype('timedelta64[D]'),
        })

        df_final.to_parquet(nombre_archivo, engine='pyarrow', compression='snappy')
        archivos_generados.append(nombre_archivo)

        del df_final, indices, probabilidades_victoria
        gc.collect()

    return {
        "archivos_generados": archivos_generados,
        "volumenes_millones": [v // 1_000_000 for v in VOLUMETRIAS],
    }


def validar_fiabilidad() -> dict:
    """Compara el dataset sintético de 5M contra la semilla real de Blizzard
    para confirmar que la generación estocástica es representativa."""
    df_real = pd.read_parquet(RUTA_LIMITES)
    df_real['pick_rate_probabilidad'] = df_real['pick_rate'] / df_real['pick_rate'].sum()

    archivo_prueba = f'{CARPETA_DATASETS}/telemetria_5M.parquet'
    if not os.path.exists(archivo_prueba):
        raise FileNotFoundError(f"No existe '{archivo_prueba}'. Corré la generación primero.")

    df_sintetico = pd.read_parquet(archivo_prueba)
    total_registros = len(df_sintetico)

    stats_sinteticas = df_sintetico.groupby('heroe').agg(
        win_rate_sintetico=('victoria', 'mean'),
        apariciones=('heroe', 'count')
    ).reset_index()
    stats_sinteticas['pick_rate_sintetico'] = stats_sinteticas['apariciones'] / total_registros

    comparacion = pd.merge(df_real, stats_sinteticas, on='heroe')
    comparacion['error_win_rate'] = (comparacion['win_rate'] - comparacion['win_rate_sintetico']).abs()
    comparacion['error_pick_rate'] = (comparacion['pick_rate_probabilidad'] - comparacion['pick_rate_sintetico']).abs()

    error_promedio_wr = float(comparacion['error_win_rate'].mean())
    aprobado = error_promedio_wr < 0.01

    detalle = comparacion[['heroe', 'win_rate', 'win_rate_sintetico', 'error_win_rate']].sort_values(
        by='error_win_rate', ascending=False
    )

    return {
        "error_promedio_win_rate": round(error_promedio_wr, 6),
        "aprobado": aprobado,
        # to_json evita el mismo problema de numpy.float64 no serializable que ya arreglamos en api.py
        "detalle": json.loads(detalle.to_json(orient="records")),
    }
