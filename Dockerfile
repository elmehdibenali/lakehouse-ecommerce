FROM python:3.11-slim-bookworm

# Java (obligatoire pour Spark) + outils systeme
RUN apt-get update && apt-get install -y --no-install-recommends \
    default-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java
# local[*] mode never needs the container's real hostname; binding the driver to
# loopback avoids a DNS lookup that otherwise fails with no network (e.g. offline
# Delta Lake checks, docker run --network none).
ENV SPARK_LOCAL_IP=127.0.0.1

RUN pip install --upgrade pip

# Les petits paquets d'abord
RUN pip install --default-timeout=1000 --retries 10 pandas matplotlib

# JupyterLab
RUN pip install --default-timeout=1000 --retries 10 jupyterlab

# Streamlit + Plotly (tableau de bord)
RUN pip install --default-timeout=1000 --retries 10 streamlit plotly

# PySpark depuis le fichier telecharge en local (pas de telechargement reseau)
COPY wheels/ /tmp/wheels/
RUN pip install /tmp/wheels/pyspark-3.5.0.tar.gz

# Tests (pytest)
RUN pip install --default-timeout=1000 --retries 10 pytest

# Delta Lake: install the Python package, then prime the Ivy jar cache by actually
# writing a throwaway Delta table now, at build time. Spark resolves
# spark.jars.packages via Ivy; once the jar and its transitive dependencies are
# cached under the image's ~/.ivy2, a later SparkSession (even with no network, e.g.
# docker run --network none) reuses the cache instead of re-downloading.
RUN pip install --default-timeout=1000 --retries 10 "delta-spark==3.2.0"
RUN python -c "\
from delta import configure_spark_with_delta_pip; \
from pyspark.sql import SparkSession; \
builder = (SparkSession.builder.appName('prime-delta-cache').master('local[1]') \
    .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension') \
    .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')); \
spark = configure_spark_with_delta_pip(builder).getOrCreate(); \
spark.range(1).write.format('delta').mode('overwrite').save('/tmp/_delta_cache_warmup'); \
spark.stop()" \
    && rm -rf /tmp/_delta_cache_warmup

WORKDIR /home/work
EXPOSE 8888 4040 8501

CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", \
     "--allow-root", "--IdentityProvider.token=", "--ServerApp.root_dir=/home/work"]