from fastapi import FastAPI, UploadFile, File, HTTPException
import cudf
import cupy as cp
import numpy as np
import time
import io

app = FastAPI(title="Nodo de Cómputo GPU - RAPIDS (cuDF / CuPy)")


@app.get("/salud")
def salud():
    return {"status": "ok", "gpu": "disponible"}


@app.post("/procesar-gpu/{motor}")
async def procesar_gpu(motor: str, archivo: UploadFile = File(...)):
    inicio = time.time()
    try:
        contenido = await archivo.read()
        buffer = io.BytesIO(contenido)

        if motor == "cuDF":
            # Equivalente directo al motor Pandas, pero corriendo en GPU.
            df = cudf.read_parquet(buffer)
            total = len(df)
            est = df.groupby('heroe').agg(
                apariciones=('heroe', 'count'),
                victorias=('victoria', 'mean')
            ).reset_index()
            est['pick_rate'] = (est['apariciones'] / total * 100) * 5
            est['win_rate'] = est['victorias'] * 100
            datos = est[['heroe', 'pick_rate', 'win_rate']].to_pandas().to_dict(orient="records")
            del df, est

        elif motor == "CuPy":
            # Motor de más bajo nivel: usamos cuDF solo para leer el parquet,
            # pero el cómputo (agregación por héroe) se hace a mano con
            # primitivas de CuPy (bincount) en vez de un groupby de alto nivel.
            df = cudf.read_parquet(buffer)
            total = len(df)

            heroe_codes, categorias = df['heroe'].factorize()
            codes_cp = heroe_codes  # factorize() ya devuelve un cupy.ndarray, no una Series
            victoria_cp = df['victoria'].astype('float32').values  # acá sí hace falta: es una Series de cuDF
            n_heroes = len(categorias)

            apariciones = cp.bincount(codes_cp, minlength=n_heroes)
            victorias_sum = cp.bincount(codes_cp, weights=victoria_cp, minlength=n_heroes)

            apariciones_host = cp.asnumpy(apariciones)
            win_rate_host = np.divide(
                cp.asnumpy(victorias_sum), apariciones_host,
                out=np.zeros(n_heroes), where=apariciones_host > 0
            ) * 100
            pick_rate_host = (apariciones_host / total * 100) * 5
            categorias_host = categorias.to_pandas().tolist()

            datos = [
                {
                    "heroe": categorias_host[i],
                    "pick_rate": float(pick_rate_host[i]),
                    "win_rate": float(win_rate_host[i]),
                }
                for i in range(n_heroes)
            ]
            del df, heroe_codes, codes_cp, victoria_cp

        else:
            raise HTTPException(status_code=400, detail=f"Motor '{motor}' no soportado en GPU. Usá 'cuDF' o 'CuPy'.")

        return {
            "motor": motor,
            "tiempo_segundos": time.time() - inicio,
            "datos": datos,
        }

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
