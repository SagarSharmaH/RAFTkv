FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY raftkv/ raftkv/
COPY dashboard/ dashboard/
COPY run_cluster.py demo_main.py ./

RUN useradd -m -u 1000 appuser && chown -R appuser:appuser /app
USER appuser

ENV DEMO_MODE=1
ENV PORT=8080
ENV DATA_DIR=/tmp/raftkv_demo_data

EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=3s --start-period=10s --retries=3 \
  CMD python -c "import os, urllib.request; urllib.request.urlopen('http://127.0.0.1:' + os.environ.get('PORT', '8080') + '/healthz')"

CMD ["python", "demo_main.py"]
