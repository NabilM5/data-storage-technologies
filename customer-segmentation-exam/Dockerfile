FROM eclipse-temurin:17-jre AS java
FROM apache/airflow:3.3.2-python3.12

COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk

COPY requirements.txt /tmp/exam-requirements.txt
RUN pip install --no-cache-dir "apache-airflow==3.3.2" -r /tmp/exam-requirements.txt

ENV PYTHONPATH=/opt/airflow/project
COPY --chown=airflow:root src /opt/airflow/project/src
COPY --chown=airflow:root tests /opt/airflow/project/tests
COPY --chown=airflow:root dags /opt/airflow/dags
