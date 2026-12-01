"""Cria um banco de metadados novo para Airflow 3 sem alterar o banco Airflow 2."""
import os
import psycopg2

conn = psycopg2.connect(
    host="postgres", port=5432, dbname="postgres", user="postgres",
    password=os.environ["POSTGRES_PASSWORD"],
)
conn.autocommit = True
try:
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", ("airflow_metadata_v3",))
        if cur.fetchone() is None:
            cur.execute('CREATE DATABASE "airflow_metadata_v3"')
finally:
    conn.close()
