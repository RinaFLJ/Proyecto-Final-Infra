import pandas as pd

def auditar_fiabilidad():
    print("🔍 Iniciando Auditoría de Fiabilidad...\n")
    
    df_real = pd.read_parquet('limites_heroes_reales.parquet')
    df_real['pick_rate_probabilidad'] = df_real['pick_rate'] / df_real['pick_rate'].sum()

    archivo_prueba = 'datasets_benchmark/telemetria_5M.parquet'
    print(f"📂 Evaluando archivo: {archivo_prueba}")
    df_sintetico = pd.read_parquet(archivo_prueba)
    total_registros = len(df_sintetico)

    print("🧮 Calculando promedios sintéticos...")
    stats_sinteticas = df_sintetico.groupby('heroe').agg(
        win_rate_sintetico=('victoria', 'mean'),
        apariciones=('heroe', 'count')
    ).reset_index()

    stats_sinteticas['pick_rate_sintetico'] = stats_sinteticas['apariciones'] / total_registros
    comparacion = pd.merge(df_real, stats_sinteticas, on='heroe')

    comparacion['error_win_rate'] = abs(comparacion['win_rate'] - comparacion['win_rate_sintetico'])
    comparacion['error_pick_rate'] = abs(comparacion['pick_rate_probabilidad'] - comparacion['pick_rate_sintetico'])

    print("\n================ REPORTE DE FIABILIDAD ================")
    reporte_visual = comparacion[['heroe', 'win_rate', 'win_rate_sintetico', 'error_win_rate']].head(10).copy()
    reporte_visual['error_win_rate'] = reporte_visual['error_win_rate'].round(6) 
    print(reporte_visual.to_string(index=False))
    
    error_promedio_wr = comparacion['error_win_rate'].mean()
    if error_promedio_wr < 0.01:
        print("\n✅ VEREDICTO: APROBADO. Integridad estocástica mantenida.")
    else:
        print("\n❌ VEREDICTO: RECHAZADO. Revisar el generador.")

if __name__ == "__main__":
    auditar_fiabilidad()