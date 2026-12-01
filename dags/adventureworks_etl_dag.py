"""Pipeline incremental AdventureWorks em tarefas explícitas no Airflow 3."""
from datetime import datetime
import os, sys

from airflow import DAG
from airflow.operators.python import PythonOperator

PROJECT_ROOT = os.getenv("AW_PROJECT_ROOT", "/opt/airflow/aw_dw_project")
sys.path.insert(0, os.path.join(PROJECT_ROOT, "etl"))
from etl_incremental import (
    DIM_JOBS, extract_to_staging, load_dim_scd1, load_dim_scd2,
    load_fact_sales, set_watermark, log_step
)


def extrair_para_staging():
    """Extrai somente registros posteriores às marcas d'água e prepara staging."""
    from datetime import datetime as dt
    resultado = {}
    jobs = [j["name"] for j in DIM_JOBS] + ["detalhe_pedido_venda"]
    for nome in jobs:
        linhas, marca = extract_to_staging(nome, full_load=False)
        resultado[nome] = {"linhas": linhas, "marca": marca.isoformat() if marca else None}
    log_step("etl_incremental", "extrair_para_staging", "SUCCESS", sum(x["linhas"] for x in resultado.values()))
    return resultado


def carregar_dimensoes(ti=None):
    """Aplica SCD 1/2; só confirma watermarks depois da carga de cada dimensão."""
    dados = ti.xcom_pull(task_ids="extrair_para_staging") or {}
    total = 0
    for job in DIM_JOBS:
        item = dados.get(job["name"], {})
        linhas, marca = item.get("linhas", 0), item.get("marca")
        if not linhas:
            continue
        if job["scd_type"] == 2:
            n = load_dim_scd2(job["table"], job["pk"], job["bk"], job["attrs"], job["name"])
        else:
            n = load_dim_scd1(job["table"], job["bk"], job["attrs"], job["name"])
        set_watermark(job["name"], datetime.fromisoformat(marca), "SUCCESS", linhas)
        log_step("etl_incremental", f"load_dim_{job['name']}", "SUCCESS", n)
        total += n
    log_step("etl_incremental", "carregar_dimensoes", "SUCCESS", total)
    return total


def carregar_fato(ti=None):
    """Executa UPSERT da fato e avança watermark apenas após sucesso."""
    dados = ti.xcom_pull(task_ids="extrair_para_staging") or {}
    item = dados.get("detalhe_pedido_venda", {})
    linhas, marca = item.get("linhas", 0), item.get("marca")
    if linhas:
        total = load_fact_sales()
        set_watermark("detalhe_pedido_venda", datetime.fromisoformat(marca), "SUCCESS", linhas)
    else:
        total = 0
    log_step("etl_incremental", "carregar_fato_vendas", "SUCCESS", total)
    return total


with DAG(
    dag_id="adventureworks_etl_incremental",
    description="ETL incremental: extração, dimensões e fato em etapas rastreáveis",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["adventureworks", "etl", "incremental", "star-schema"],
) as dag:
    extrair = PythonOperator(task_id="extrair_para_staging", python_callable=extrair_para_staging)
    dimensoes = PythonOperator(task_id="carregar_dimensoes", python_callable=carregar_dimensoes)
    fato = PythonOperator(task_id="carregar_fato_vendas", python_callable=carregar_fato)
    extrair >> dimensoes >> fato
