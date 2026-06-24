from playwright.sync_api import sync_playwright
import pandas as pd

def extraer_estadisticas_blizzard():
    URL = "https://overwatch.blizzard.com/es-es/rates/?input=PC&map=all-maps&region=Americas&role=All&rq=0&tier=All"
    
    print("Iniciando extracción automatizada de Blizzard...")
    with sync_playwright() as p:
        # Abrimos visible para evitar bloqueos y asegurar que cargue la tabla
        browser = p.chromium.launch(headless=False, slow_mo=50)
        page = browser.new_page()
        
        print("Cargando la página...")
        page.goto(URL, wait_until="domcontentloaded")
        
        print("Esperando la inyección de los datos...")
        # Esperamos al selector dinámico de Blizzard
        page.wait_for_selector('[id$="-pickrate-value"]', timeout=30000) 
        
        print("¡Datos detectados! Procesando matriz...")
        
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
        print("Extracción exitosa. Navegador cerrado.")
        
    return pd.DataFrame(datos_extraidos)

# Ejecución principal
if __name__ == "__main__":
    df_heroes = extraer_estadisticas_blizzard()

    print("\nLimpiando métricas para el Benchmark...")
    
    # Limpieza robusta: eliminamos caracteres especiales, el símbolo %, 
    # el espacio invisible \xa0, y convertimos la coma decimal al punto decimal de Python
    for col in ['win_rate', 'pick_rate']:
        df_heroes[col] = (
            df_heroes[col]
            .str.replace('%', '', regex=False)
            .str.replace('\xa0', '', regex=False)
            .str.replace(',', '.', regex=False)
            .astype(float) / 100
        )

    print("\n--- Muestra de los datos extraídos ---")
    print(df_heroes.head(10))

    # Exportación al formato columnar para tu Fase 2
    nombre_archivo = 'limites_heroes_reales.parquet'
    df_heroes.to_parquet(nombre_archivo, engine='pyarrow')
    print(f"\n[OK] Archivo '{nombre_archivo}' generado con éxito.")