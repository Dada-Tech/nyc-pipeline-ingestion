FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY ingest_data.py .

# ENTRYPOINT rather than CMD, so you can append arguments
ENTRYPOINT ["python", "ingest_data.py"]
