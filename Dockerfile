FROM apache/airflow:2.7.2
USER root
# Устанавливаем системные утилиты для работы с сетью
RUN apt-get update && apt-get install -y \
    iputils-ping \
    curl \
    build-essential \
    && apt-get clean

USER airflow
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt