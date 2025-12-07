FROM apache/airflow:2.7.1-python3.9

USER root

# Install system dependencies
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    gcc \
    g++ \
    libpq-dev \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# Install Python packages for Yahoo Finance
RUN pip install --no-cache-dir \
    psycopg2-binary \
    pandas \
    numpy \
    yfinance \
    sqlalchemy

# Create directories
RUN mkdir -p /opt/airflow/scripts /opt/airflow/logs

WORKDIR /opt/airflow