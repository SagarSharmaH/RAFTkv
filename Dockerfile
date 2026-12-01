FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY raftkv/ raftkv/
COPY dashboard/ dashboard/
COPY run_cluster.py .

EXPOSE 8001
ENTRYPOINT ["python", "-m", "raftkv.server"]
