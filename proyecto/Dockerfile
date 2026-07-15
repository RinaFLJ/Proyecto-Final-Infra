# Imagen oficial de RAPIDS con cuDF y CuPy preinstalados.
# Tag confirmado en Docker Hub (rapidsai/base) al momento de armar esto.
# Si en el futuro esto vuelve a fallar con "not found", revisá el tag vigente en:
# https://hub.docker.com/r/rapidsai/base/tags
FROM rapidsai/base:25.10-cuda12-py3.13

WORKDIR /app

USER root
RUN pip install fastapi uvicorn python-multipart

COPY gpu_service.py /app/gpu_service.py

EXPOSE 8888

CMD ["uvicorn", "gpu_service:app", "--host", "0.0.0.0", "--port", "8888"]
