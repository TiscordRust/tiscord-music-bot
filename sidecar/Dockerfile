FROM python:3.12-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends nodejs ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir --upgrade "yt-dlp[default]" "bgutil-ytdlp-pot-provider"

RUN useradd -m -u 10001 sidecar
WORKDIR /app
COPY server.py /app/server.py
RUN chown -R sidecar:sidecar /app

USER sidecar
ENV BIND_HOST=127.0.0.1
ENV PORT=4420
ENV POT_PROVIDER_URL=http://127.0.0.1:4416

EXPOSE 4420
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:' + __import__('os').environ.get('PORT', '4420') + '/healthz', timeout=3)"

CMD ["python3", "/app/server.py"]
