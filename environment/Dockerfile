FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
        jq \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY data /app/data
COPY spec /app/spec
COPY src /app/src

CMD ["python3", "/app/src/recover.py", "--data", "/app/data", "--out", "/app/out/recovery.json"]
