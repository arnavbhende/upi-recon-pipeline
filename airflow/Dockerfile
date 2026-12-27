# Airflow image that can also run this project's PySpark jobs.
FROM apache/airflow:3.4.1-python3.12

# Spark runs on the JVM. default-jre-headless is Java 17 or 21 depending on the
# Debian release of the base image; PySpark 4 supports both.
# procps provides `ps`, which Spark's launch scripts use.
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow
COPY airflow/requirements.txt /tmp/requirements.txt
# Pinning apache-airflow stops pip from up- or downgrading Airflow itself.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt
