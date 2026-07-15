import pandas as pd

# 1. Leer el archivo Parquet
df = pd.read_parquet('limites_heroes_reales.parquet')

# 2. Imprimir la tabla en formato Markdown (fácil de leer)
print("\n--- TABLA COMPLETA DE HÉROES ---")
print(df.to_markdown(index=False))

# 3. Guardar como CSV (para abrir en Excel/LibreOffice sin errores)
df.to_csv('limites_heroes_reales.csv', index=False, sep=';')

print("\n[OK] Archivo 'limites_heroes_reales.csv' guardado. Ya puedes abrirlo en cualquier Excel.")