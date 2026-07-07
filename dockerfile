FROM apache/airflow:2.10.0

USER root
RUN apt-get update && \
    apt-get -y install git && \
    apt-get clean

USER airflow

RUN pip install airflow-providers-snowflake