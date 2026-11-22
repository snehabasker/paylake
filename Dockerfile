# Local Spark + Delta runtime mirroring Databricks Runtime 15.4 LTS (Spark 3.5, Python 3.11, Java 17).
FROM python:3.11-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*
# Same non-root uid as the official Airflow image, so both containers can write the shared /data volume.
RUN useradd --uid 50000 --gid 0 --create-home paylake \
 && mkdir -p /data /app && chown 50000:0 /data /app
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PYTHONUNBUFFERED=1 \
    PAYLAKE_DATA=/data

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir -e ".[local,dev]"

USER paylake
# Download the Delta jars at build time (into ~/.ivy2) so containers start offline and fast.
RUN PAYLAKE_DATA=/tmp/warm python -c "from paylake.spark import get_spark; get_spark().stop()" && rm -rf /tmp/warm

COPY --chown=50000:0 . .
CMD ["paylake", "--help"]
