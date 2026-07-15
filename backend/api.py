from fastapi import FastAPI, HTTPException
import pandas as pd
import polars as pl
import dask.dataframe as dd
import requests
import time
import os
import gc
import json
import uuid
import threading
from pipeline import scrapear_blizzard, generar_datasets, validar_fiabilidad

app = FastAPI(title="Motor de Cómputo Overwatch")

# Almacén de trabajos en memoria: job_id -> {status, resultado, error}
# status puede ser: "pendiente" | "procesando" | "completado" | "error"
trabajos = {}


def _ejecutar_motor(job_id: str, motor: str, millones: int, gpu_ip: str):
    """Corre en un hilo en segundo plano. El cliente (Streamlit) nunca
    espera conectado a esto: solo consulta /estado/{job_id} cada tanto."""
    trabajos[job_id]["status"] = "procesando"
    archivo = f'datasets_benchmark/telemetria_{millones}M.parquet'
    inicio = time.time()

    try:
        if not os.path.exists(archivo):
            raise FileNotFoundError("Archivo no encontrado en el Data Lake")

        # ==========================================
        # MOTORES GPU (cuDF / CuPy): se reenvía el archivo al nodo remoto
        # ==========================================
        if motor in ("cuDF", "CuPy"):
            if not gpu_ip:
                raise ValueError("Falta el parámetro gpu_ip para usar un motor GPU.")

            with open(archivo, "rb") as f:
                try:
                    resp = requests.post(
                        f"http://{gpu_ip}:8888/procesar-gpu/{motor}",
                        files={"archivo": (os.path.basename(archivo), f, "application/octet-stream")},
                        timeout=300,
                    )
                except requests.exceptions.ConnectionError:
                    raise ConnectionError(f"No se pudo conectar al nodo GPU en {gpu_ip}:8888. ¿Está corriendo el contenedor?")
                except requests.exceptions.Timeout:
                    raise TimeoutError("El nodo GPU no respondió a tiempo (timeout de 300s).")

            if resp.status_code != 200:
                raise RuntimeError(f"Error del nodo GPU: {resp.text}")

            datos = resp.json()["datos"]

        # ==========================================
        # CÁLCULO DE PICK RATE (x5 por formato 5v5) Y WIN RATE
        # ==========================================
        elif motor == "Pandas":
            df = pd.read_parquet(archivo)
            total = len(df)
            est = df.groupby('heroe').agg(apariciones=('heroe', 'count'), victorias=('victoria', 'mean')).reset_index()
            est['pick_rate'] = ((est['apariciones'] / total) * 100) * 5
            est['win_rate'] = est['victorias'] * 100
            datos = json.loads(est[['heroe', 'pick_rate', 'win_rate']].to_json(orient="records"))
            del df, est

        elif motor == "Polars":
            df = pl.read_parquet(archivo)
            total = df.height
            est = df.group_by("heroe").agg(
                ((pl.col("heroe").count() / total * 100) * 5).alias("pick_rate"),
                (pl.col("victoria").mean() * 100).alias("win_rate")
            ).to_pandas()
            datos = json.loads(est.to_json(orient="records"))
            del df, est

        elif motor == "Dask":
            df = dd.read_parquet(archivo)
            total = df.shape[0].compute()
            est = df.groupby('heroe').agg({'victoria': ['count', 'mean']}).compute()
            est.columns = ['apariciones', 'victorias_prom']
            est = est.reset_index()
            est['pick_rate'] = ((est['apariciones'] / total) * 100) * 5
            est['win_rate'] = est['victorias_prom'] * 100
            datos = json.loads(est[['heroe', 'pick_rate', 'win_rate']].to_json(orient="records"))
            del df, est

        else:
            raise ValueError(f"Motor '{motor}' no soportado.")

        gc.collect()

        trabajos[job_id].update({
            "status": "completado",
            "resultado": {
                "motor": motor,
                "tiempo_segundos": time.time() - inicio,
                "datos": datos,
            },
        })

    except Exception as e:
        trabajos[job_id].update({"status": "error", "error": str(e)})


@app.post("/procesar/{motor}/{millones}")
def encolar_trabajo(motor: str, millones: int, gpu_ip: str = None):
    """Encola el trabajo y devuelve un job_id al instante. No espera a que
    termine el cómputo: eso corre en segundo plano vía _ejecutar_motor."""
    job_id = str(uuid.uuid4())
    trabajos[job_id] = {"status": "pendiente", "resultado": None, "error": None}

    hilo = threading.Thread(
        target=_ejecutar_motor, args=(job_id, motor, millones, gpu_ip), daemon=True
    )
    hilo.start()

    return {"job_id": job_id}


@app.get("/estado/{job_id}")
def consultar_estado(job_id: str):
    trabajo = trabajos.get(job_id)
    if trabajo is None:
        raise HTTPException(status_code=404, detail="job_id no encontrado")
    return trabajo


# ==========================================
# PIPELINE DE ACTUALIZACIÓN DE DATOS (Meta Actual de Blizzard)
# ==========================================

@app.post("/pipeline/scrapear")
def endpoint_scrapear():
    try:
        resumen = scrapear_blizzard()
        return {"status": "ok", **resumen}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error en scraping: {str(e)}")


@app.post("/pipeline/generar")
def endpoint_generar():
    try:
        resumen = generar_datasets()
        return {"status": "ok", **resumen}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error generando datasets: {str(e)}")


@app.post("/pipeline/validar")
def endpoint_validar():
    try:
        resumen = validar_fiabilidad()
        return {"status": "ok", **resumen}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error validando: {str(e)}")