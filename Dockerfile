FROM python:3.11-slim-bookworm

# Java (obligatoire pour Spark) + outils systeme
RUN apt-get update && apt-get install -y --no-install-recommends \
    default-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java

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

WORKDIR /home/work
EXPOSE 8888 4040 8501

CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", \
     "--allow-root", "--IdentityProvider.token=", "--ServerApp.root_dir=/home/work"]