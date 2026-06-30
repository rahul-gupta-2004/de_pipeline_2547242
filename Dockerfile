FROM apache/airflow:2.9.0

USER root
RUN apt-get update && apt-get install -y gcc default-libmysqlclient-dev && apt-get clean

USER airflow
RUN pip install --no-cache-dir \
    apache-airflow-providers-mysql \
    pymysql \
    pandas \
    sqlalchemy
