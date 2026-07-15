import pandas as pd
import polars as pl
import numpy as np
import time
import os
import gc

def ejecutar_benchmark_etl():
    volumetrias = [5, 10, 15, 20, 25]
    resultados = []

    print("🚀 INICIANDO BENCHMARK ETL (TEXTOS, FECHAS Y MATEMÁTICA)")
    print("Pandas (1 Núcleo) vs Polars (Multi-Núcleo)\n")

    for millones in volumetrias:
        archivo = f'datasets_benchmark/telemetria_{millones}M.parquet'
        print(f"\n📊 ROUND {millones}M: EVALUANDO {millones} MILLONES DE REGISTROS")
        print(f"==================================================")

        if not os.path.exists(archivo):
            continue

        # ==========================================
        # 1. PRUEBA PANDAS
        # ==========================================
        print("⏳ Ejecutando Pandas...")
        df_pandas = pd.read_parquet(archivo)
        
        inicio_pandas = time.time()
        
        # Extracción de Fechas (Muy costoso en Pandas)
        df_pandas['año'] = df_pandas['fecha_partida'].dt.year
        df_pandas['mes'] = df_pandas['fecha_partida'].dt.month
        
        # Concatenación de Texto (El terror de Python)
        df_pandas['clave_analisis'] = df_pandas['region'] + '-' + df_pandas['heroe']
        
        # Matemática
        df_pandas['indice_impacto'] = (
            (df_pandas['danio_infligido'] + (df_pandas['sanacion_realizada'] * 1.5)) / 
            np.sqrt(df_pandas['tiempo_objetivo_segundos'] + 1)
        ) * df_pandas['victoria']

        # Agrupación de Alta Cardinalidad
        resultado_pandas = (
            df_pandas.groupby(['clave_analisis', 'año', 'mes'])
            .agg(
                impacto_promedio=('indice_impacto', 'mean'),
                win_rate=('victoria', 'mean')
            )
            .reset_index()
        )
        
        tiempo_pandas = time.time() - inicio_pandas
        print(f"⏱️  Pandas terminó en: {tiempo_pandas:.4f} s")
        
        del df_pandas, resultado_pandas
        gc.collect()

        # ==========================================
        # 2. PRUEBA POLARS
        # ==========================================
        print("⏳ Ejecutando Polars...")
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
            .agg(
                pl.col('indice_impacto').mean().alias('impacto_promedio'),
                pl.col('victoria').mean().alias('win_rate')
            )
            .collect()
        )
        
        tiempo_polars = time.time() - inicio_polars
        print(f"⏱️  Polars terminó en: {tiempo_polars:.4f} s")
        
        del df_polars, resultado_polars
        gc.collect()

        # ==========================================
        # RESULTADOS
        # ==========================================
        mejora = tiempo_pandas / tiempo_polars if tiempo_polars > 0 else 0
        resultados.append({
            'Registros (M)': millones,
            'Pandas (Seg)': round(tiempo_pandas, 4),
            'Polars (Seg)': round(tiempo_polars, 4),
            'Aceleracion': f"{mejora:.2f}x"
        })

    if resultados:
        df_resultados = pd.DataFrame(resultados)
        print("\n🏆 REPORTE FINAL DE ESCALABILIDAD ETL 🏆")
        print(df_resultados.to_markdown(index=False))
        df_resultados.to_csv('resultados_benchmark_etl.csv', index=False, sep=';')

if __name__ == "__main__":
    ejecutar_benchmark_etl()