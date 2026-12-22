FROM python:3.12-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
# PySpark 3.5 uses setuptools' distutils on Python 3.12. MLflow 3.6 uses SQLAlchemy 2.0.
RUN pip install --no-cache-dir setuptools==80.9.0 sqlalchemy==2.0.44
RUN pip install --no-cache-dir jupyterlab==4.5.0
RUN pip install --no-cache-dir kafka-python==2.3.3 pandas==2.3.3

ENV SPARK_LOCAL_IP=127.0.0.1
WORKDIR /app
