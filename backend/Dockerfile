FROM python:3.10-slim

WORKDIR /app

RUN apt-get update && apt-get install -y build-essential
RUN pip install fastapi uvicorn pandas polars "dask[dataframe]" pyarrow fastparquet requests
RUN pip install playwright
RUN playwright install --with-deps chromium

COPY api.py /app/api.py
COPY pipeline.py /app/pipeline.py

EXPOSE 8000

CMD ["uvicorn", "api:app", "--host", "0.0.0.0", "--port", "8000"]