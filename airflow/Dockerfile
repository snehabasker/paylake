# Airflow 3 + the paylake package (and a JVM, since tasks run local Spark).
FROM apache/airflow:3.1.3-python3.11

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
 && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /data && chown 50000:0 /data   # shared volume, same uid as the spark image
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PAYLAKE_DATA=/data

USER airflow
COPY --chown=airflow:root pyproject.toml README.md /opt/paylake/
COPY --chown=airflow:root src /opt/paylake/src
RUN pip install --no-cache-dir -e "/opt/paylake[local]" pytest
RUN PAYLAKE_DATA=/tmp/warm python -c "from paylake.spark import get_spark; get_spark().stop()" && rm -rf /tmp/warm
