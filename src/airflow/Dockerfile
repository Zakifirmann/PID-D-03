FROM apache/airflow:2.8.1

USER airflow
COPY --chown=airflow:root src/airflow/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

USER root
RUN mkdir -p /opt/airflow/app/src /tmp/greenhouse_etl && \
    chown -R airflow:root /opt/airflow/app /tmp/greenhouse_etl

COPY --chown=airflow:root src/etl /opt/airflow/app/src/etl
COPY --chown=airflow:root src/spark /opt/airflow/app/src/spark
COPY --chown=airflow:root src/simulator /opt/airflow/app/src/simulator
RUN touch /opt/airflow/app/src/__init__.py && chown airflow:root /opt/airflow/app/src/__init__.py

COPY --chown=airflow:root src/dags/greenhouse_hourly_etl.py /opt/airflow/dags/greenhouse_hourly_etl.py
COPY --chown=airflow:root src/airflow/entrypoint.sh /opt/airflow/entrypoint.sh
RUN chmod +x /opt/airflow/entrypoint.sh

USER airflow
ENV PYTHONPATH=/opt/airflow/app \
    PYTHONUNBUFFERED=1

ENTRYPOINT ["/opt/airflow/entrypoint.sh"]
