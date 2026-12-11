# Micro-exporteur Prometheus CPU/RAM des conteneurs CryptoSentinel (natif ARM64 & AMD64).
FROM python:3.11-slim

WORKDIR /app
RUN pip install --no-cache-dir docker==7.1.0 prometheus-client==0.21.0
COPY exporter.py /app/exporter.py

EXPOSE 9108
CMD ["python", "-u", "/app/exporter.py"]
