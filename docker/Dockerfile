# syntax=docker/dockerfile:1.7
FROM python:3.12-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# Spark needs a JRE
RUN apt-get update && apt-get install -y --no-install-recommends \
    default-jre-headless \
    procps \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir uv==0.5.11

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src/ ./src/

RUN uv venv /opt/venv --python 3.12 && \
    . /opt/venv/bin/activate && \
    uv pip install --no-cache .

ENV PATH="/opt/venv/bin:$PATH" \
    PYSPARK_PYTHON=python \
    PYSPARK_DRIVER_PYTHON=python

ENTRYPOINT ["streaming"]
CMD ["--help"]
