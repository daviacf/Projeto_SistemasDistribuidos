# Uma única imagem para coordenadores e workers.
FROM python:3.12-slim
# bc = programa legado que o worker expõe como serviço (wrapper)
RUN apt-get update && apt-get install -y --no-install-recommends bc && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY *.py painel.html ./
ENV PYTHONUNBUFFERED=1
CMD ["python", "worker.py"]
