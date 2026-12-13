FROM python:3.11-slim AS base
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends default-jre-headless curl \
    && rm -rf /var/lib/apt/lists/*
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir ".[postgres,aws,spark,parquet,ge]"
COPY config ./config
COPY sample_data ./sample_data
RUN useradd -m sentinel && chown -R sentinel /app
USER sentinel
ENTRYPOINT ["sentinel"]
CMD ["--help"]
