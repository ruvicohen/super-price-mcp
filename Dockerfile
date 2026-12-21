# Image for running the ingest outside GitHub Actions (e.g. a Cloud Run job in
# Israel for chains that block foreign servers).
FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
COPY config ./config
RUN apt-get update && apt-get install -y --no-install-recommends libatomic1 \
 && pip install --no-cache-dir ".[ingest]" \
 && python -m playwright install --with-deps chromium \
 && rm -rf /var/lib/apt/lists/*
ENV TZ=Asia/Jerusalem
ENTRYPOINT ["python", "-m", "pricemap.ingest.run"]
