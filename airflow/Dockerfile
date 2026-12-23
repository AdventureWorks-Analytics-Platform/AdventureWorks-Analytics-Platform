# Airflow image for the AdventureWorks pipeline: the project and dbt each get their
# own virtualenv, so their pins never clash with Airflow's.
FROM apache/airflow:3.4.1-python3.11

USER root
# FreeTDS: an open-source ODBC driver for SQL Server (SQL login over TCP).
RUN apt-get update \
    && apt-get install -y --no-install-recommends unixodbc tdsodbc \
    && rm -rf /var/lib/apt/lists/* \
    && printf '[FreeTDS]\nDriver=/usr/lib/x86_64-linux-gnu/odbc/libtdsodbc.so\n' >> /etc/odbcinst.ini

USER airflow
COPY requirements.txt requirements-dbt.txt /tmp/
RUN python -m venv /opt/airflow/aw-venv \
    && /opt/airflow/aw-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt \
    && python -m venv /opt/airflow/dbt-venv \
    && /opt/airflow/dbt-venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt
# pytest in Airflow's own env, for tests/test_airflow_dag.py.
RUN pip install --no-cache-dir pytest

COPY --chmod=755 airflow/start.sh /opt/airflow/start.sh
