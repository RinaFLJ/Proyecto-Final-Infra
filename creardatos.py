import os
import gc
import pandas as pd
import numpy as np

def generar_datasets_escalonados():
    carpeta_salida = 'datasets_benchmark'
    os.makedirs(carpeta_salida, exist_ok=True)
    print(f"📁 Directorio '{carpeta_salida}' listo.\n")

    print("Cargando semilla de límites reales...")
    df_seed = pd.read_parquet('limites_heroes_reales.parquet')
    
    # Mantenemos hasta 25M. Con las nuevas columnas, este archivo pesará bastante en RAM.
    volumetrias = [5_000_000, 10_000_000, 15_000_000, 20_000_000, 25_000_000]
    regiones = ['US-West', 'US-East', 'SA-Brazil', 'EU-West', 'KR-Seoul']

    for num_registros in volumetrias:
        millones = num_registros // 1_000_000
        nombre_archivo = f"{carpeta_salida}/telemetria_{millones}M.parquet"
        
        print(f"⏳ Generando dataset ETL de {millones} millones de registros...")
        
        indices = np.random.choice(
            len(df_seed), size=num_registros, p=df_seed['pick_rate'] / df_seed['pick_rate'].sum()
        )
        probabilidades_victoria = df_seed.iloc[indices]['win_rate'].values

        df_final = pd.DataFrame({
            'jugador_id': np.random.randint(1000000, 9999999, num_registros, dtype=np.int32),
            'heroe': df_seed.iloc[indices]['heroe'].values,
            'region': np.random.choice(regiones, num_registros),
            'victoria': (np.random.rand(num_registros) < probabilidades_victoria).astype(np.int8),
            'danio_infligido': np.random.randint(5000, 25000, num_registros, dtype=np.int32),
            'sanacion_realizada': np.random.randint(0, 15000, num_registros, dtype=np.int32),
            'tiempo_objetivo_segundos': np.random.randint(0, 300, num_registros, dtype=np.int16),
            'fecha_partida': np.datetime64('2022-10-04') + np.random.randint(0, 1350, num_registros).astype('timedelta64[D]')
        })

        print(f"💾 Guardando {nombre_archivo}...")
        df_final.to_parquet(nombre_archivo, engine='pyarrow', compression='snappy')
        
        del df_final, indices, probabilidades_victoria
        gc.collect()
        
        print(f"✅ {nombre_archivo} completado.\n")

    print("🚀 ¡Generación completada! Todos los datasets están listos.")

if __name__ == "__main__":
    np.random.seed(42)
    generar_datasets_escalonados()