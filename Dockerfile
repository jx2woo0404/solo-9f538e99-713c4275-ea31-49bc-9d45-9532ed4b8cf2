FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    VDISK_DB=/data/vdisk.db \
    VDISK_PACKAGES=/data/packages \
    VDISK_HOST=0.0.0.0 \
    VDISK_PORT=8080 \
    VDISK_THREADS=8

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY vdiskbackup ./vdiskbackup

RUN useradd --system --uid 10001 --home-dir /app appuser \
 && mkdir -p /data/packages \
 && chown -R appuser:appuser /app /data

USER appuser
VOLUME ["/data"]
EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/api/disk', timeout=3).read()"]

CMD ["python", "-m", "vdiskbackup"]
