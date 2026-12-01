
"""Carga inicial manual do DW: calendário e carga completa."""

from datetime import datetime, date
import os
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator
from sqlalchemy import MetaData, Table
from sqlalchemy.dialects.postgresql import insert

PROJECT_ROOT = os.getenv("AW_PROJECT_ROOT", "/opt/airflow/aw_dw_project")
sys.path.insert(0, os.path.join(PROJECT_ROOT, "etl"))

from etl_incremental import run, get_engines
from load_dim_date import build_calendar


def popular_dimensao_calendario():
    _, engine = get_engines()

    df = build_calendar(
        date(2005, 1, 1),
        date(2030, 12, 31)
    )

    # Acessa a tabela existente no PostgreSQL
    metadata = MetaData()

    dim_data = Table(
        "dim_data",
        metadata,
        schema="dw",
        autoload_with=engine
    )

    # Prepara a inserção sem apagar os registros existentes
    comando = insert(dim_data).on_conflict_do_nothing(
        index_elements=["chave_data"]
    )

    registros = df.to_dict(orient="records")

    # Insere em lotes, ignorando chaves de data já cadastradas
    with engine.begin() as conn:
        for inicio in range(0, len(registros), 1000):
            lote = registros[inicio:inicio + 1000]
            conn.execute(comando, lote)


def carga_completa_dimensoes_e_fato():
    run(full_load=True)


with DAG(
    dag_id="adventureworks_carga_inicial",
    description="Carga inicial manual do Data Warehouse AdventureWorks",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["adventureworks", "etl", "carga-inicial"],
) as dag:

    calendario = PythonOperator(
        task_id="popular_dimensao_calendario",
        python_callable=popular_dimensao_calendario
    )

    carga = PythonOperator(
        task_id="carga_completa_dimensoes_e_fato",
        python_callable=carga_completa_dimensoes_e_fato
    )

    calendario >> carga
