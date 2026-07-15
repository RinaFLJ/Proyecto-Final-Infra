FROM python:3.10-slim

WORKDIR /app

RUN pip install \
    streamlit==1.51.0 \
    pandas==2.2.3 \
    numpy==1.26.4 \
    pyarrow==18.1.0 \
    requests==2.32.3 \
    altair

COPY app.py /app/app.py
COPY .streamlit /app/.streamlit

EXPOSE 8501

CMD ["streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0", "--server.enableCORS=false", "--server.enableWebsocketCompression=false"]