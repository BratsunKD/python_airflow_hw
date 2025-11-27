FROM apache/airflow:2.9.3-python3.11

ENV AIRFLOW_HOME=/opt/airflow
WORKDIR ${AIRFLOW_HOME}

USER root
COPY pyproject.toml ./
COPY src ./src
RUN chown -R airflow:0 ${AIRFLOW_HOME}


USER airflow
RUN pip install --no-cache-dir .

COPY dags ${AIRFLOW_HOME}/dags
COPY output ${AIRFLOW_HOME}/output



