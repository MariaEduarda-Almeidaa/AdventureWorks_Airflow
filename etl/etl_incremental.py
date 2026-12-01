import hashlib
import logging
import os
from pathlib import Path
from datetime import datetime

import pandas as pd
from sqlalchemy import create_engine, text
from airflow.hooks.base import BaseHook
from sqlalchemy.engine import URL

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("etl_adventureworks")

SRC_AIRFLOW_CONN_ID = "adventureworks_sqlserver"
DW_AIRFLOW_CONN_ID = "adventureworks_postgres"
EXTRACT_DIR = Path(os.getenv("EXTRACT_DIR", str(Path(__file__).resolve().parent.parent / "data" / "extracts")))


def _engine_from_airflow_connection(conn_id: str, dialect: str):
    """Cria engine usando credenciais cadastradas em Admin > Connections no Airflow."""
    airflow_conn = BaseHook.get_connection(conn_id)
    extra = airflow_conn.extra_dejson or {}
    if dialect == "mssql":
        query = {
            "driver": extra.get("driver", "ODBC Driver 18 for SQL Server"),
            "TrustServerCertificate": str(extra.get("TrustServerCertificate", "yes")),
        }
        url = URL.create(
            "mssql+pyodbc", username=airflow_conn.login, password=airflow_conn.password,
            host=airflow_conn.host, port=airflow_conn.port or 1433,
            database=airflow_conn.schema or "AdventureWorks2016", query=query,
        )
    else:
        url = URL.create(
            "postgresql+psycopg2", username=airflow_conn.login, password=airflow_conn.password,
            host=airflow_conn.host, port=airflow_conn.port or 5432,
            database=airflow_conn.schema or "adventureworks_dw",
        )
    return create_engine(url, pool_pre_ping=True)


src_engine = None
dw_engine = None


def get_engines():
    global src_engine, dw_engine
    if src_engine is None:
        src_engine = _engine_from_airflow_connection(SRC_AIRFLOW_CONN_ID, "mssql")
    if dw_engine is None:
        dw_engine = _engine_from_airflow_connection(DW_AIRFLOW_CONN_ID, "postgres")
    return src_engine, dw_engine


def get_dw_engine():
    return get_engines()[1]

def get_watermark(table_name: str, full_load: bool) -> datetime:
    _, dw_engine = get_engines()
    if full_load:
        return datetime(1900, 1, 1)
    with dw_engine.begin() as conn:
        row = conn.execute(
            text("SELECT ultima_extracao_em FROM ctrl.marca_agua_etl WHERE tabela_origem = :t"),
            {"t": table_name},
        ).fetchone()
        if row:
            return row[0]
        conn.execute(
            text(
                "INSERT INTO ctrl.marca_agua_etl (tabela_origem, ultima_extracao_em) "
                "VALUES (:t, '1900-01-01') ON CONFLICT (tabela_origem) DO NOTHING"
            ),
            {"t": table_name},
        )
        return datetime(1900, 1, 1)


def set_watermark(table_name: str, new_ts: datetime, status: str, rows: int):
    _, dw_engine = get_engines()
    with dw_engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO ctrl.marca_agua_etl
                    (tabela_origem, ultima_extracao_em, ultima_exec_iniciada,
                     ultima_exec_finalizada, status_ultima_exec, linhas_processadas)
                VALUES (:t, :ts, :ts, now(), :status, :rows)
                ON CONFLICT (tabela_origem) DO UPDATE SET
                    ultima_extracao_em = EXCLUDED.ultima_extracao_em,
                    ultima_exec_finalizada = now(),
                    status_ultima_exec = EXCLUDED.status_ultima_exec,
                    linhas_processadas = EXCLUDED.linhas_processadas
                """
            ),
            {"t": table_name, "ts": new_ts, "status": status, "rows": rows},
        )


def log_step(process: str, step: str, status: str, rows: int, message: str = ""):
    _, dw_engine = get_engines()
    with dw_engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO ctrl.log_etl (nome_processo, nome_etapa, finalizado_em, status, linhas_afetadas, mensagem)
                VALUES (:p, :s, now(), :st, :r, :m)
                """
            ),
            {"p": process, "s": step, "st": status, "r": rows, "m": message},
        )


def row_hash(*values) -> str:
    """Gera hash MD5 dos atributos rastreados para detectar mudanças (SCD2)."""
    raw = "|".join("" if v is None else str(v) for v in values)
    return hashlib.md5(raw.encode("utf-8")).hexdigest()

EXTRACT_QUERIES = {
    "cliente": """
        SELECT c.CustomerID AS id_cliente,
               COALESCE(s.Name, p.FirstName + ' ' + p.LastName, 'Cliente sem identificação') AS nome_cliente,
               p.FirstName + ' ' + p.LastName AS nome_pessoa,
               s.Name AS nome_loja,
               CASE WHEN c.StoreID IS NOT NULL THEN 'Store' ELSE 'Individual' END AS tipo_cliente,
               a.City AS cidade, sp.Name AS estado_provincia, cr.Name AS pais_regiao,
               a.PostalCode AS codigo_postal, c.ModifiedDate AS data_modificacao
        FROM Sales.Customer c
        LEFT JOIN Person.Person p ON p.BusinessEntityID = c.PersonID
        LEFT JOIN Sales.Store s ON s.BusinessEntityID = c.StoreID
        OUTER APPLY (
            SELECT TOP (1) a.City, a.StateProvinceID, a.PostalCode
            FROM Person.BusinessEntityAddress bea
            JOIN Person.Address a ON a.AddressID = bea.AddressID
            WHERE bea.BusinessEntityID = COALESCE(c.StoreID, c.PersonID)
            ORDER BY bea.AddressID DESC
        ) a
        LEFT JOIN Person.StateProvince sp ON sp.StateProvinceID = a.StateProvinceID
        LEFT JOIN Person.CountryRegion cr ON cr.CountryRegionCode = sp.CountryRegionCode
        WHERE c.ModifiedDate > :watermark
    """,
    "produto": """
        SELECT p.ProductID AS id_produto, p.Name AS nome_produto, p.ProductNumber AS numero_produto,
               p.Color AS cor, p.Size AS tamanho, psc.Name AS nome_subcategoria, pc.Name AS nome_categoria,
               p.StandardCost AS custo_padrao, p.ListPrice AS preco_tabela, p.ModifiedDate AS data_modificacao
        FROM Production.Product p
        LEFT JOIN Production.ProductSubcategory psc ON psc.ProductSubcategoryID = p.ProductSubcategoryID
        LEFT JOIN Production.ProductCategory pc ON pc.ProductCategoryID = psc.ProductCategoryID
        WHERE p.ModifiedDate > :watermark
    """,
    "vendedor": """
        SELECT sp.BusinessEntityID AS id_funcionario, per.FirstName + ' ' + per.LastName AS nome_completo,
               e.JobTitle AS cargo, sp.ModifiedDate AS data_modificacao
        FROM Sales.SalesPerson sp
        JOIN HumanResources.Employee e ON e.BusinessEntityID = sp.BusinessEntityID
        JOIN Person.Person per ON per.BusinessEntityID = sp.BusinessEntityID
        WHERE sp.ModifiedDate > :watermark
    """,
    "territorio": """
        SELECT TerritoryID AS id_territorio, Name AS nome_territorio,
               CountryRegionCode AS codigo_pais_regiao, [Group] AS grupo_territorio, ModifiedDate AS data_modificacao
        FROM Sales.SalesTerritory
        WHERE ModifiedDate > :watermark
    """,
    "oferta_especial": """
        SELECT SpecialOfferID AS id_oferta_especial, Description AS descricao,
               DiscountPct AS percentual_desconto, Type AS tipo_promocao, Category AS categoria_promocao,
               StartDate AS data_inicio, EndDate AS data_fim, ModifiedDate AS data_modificacao
        FROM Sales.SpecialOffer
        WHERE ModifiedDate > :watermark
    """,
    "metodo_envio": """
        SELECT ShipMethodID AS id_metodo_envio, Name AS nome, ShipBase AS base_envio,
               ShipRate AS taxa_envio, ModifiedDate AS data_modificacao
        FROM Purchasing.ShipMethod
        WHERE ModifiedDate > :watermark
    """,
    "detalhe_pedido_venda": """
        SELECT sod.SalesOrderDetailID AS id_detalhe_pedido, soh.SalesOrderNumber AS numero_pedido_venda,
               ROW_NUMBER() OVER (PARTITION BY sod.SalesOrderID ORDER BY sod.SalesOrderDetailID) AS numero_linha_pedido,
               soh.OrderDate AS data_pedido, soh.ShipDate AS data_envio, soh.DueDate AS data_vencimento,
               soh.CustomerID AS id_cliente, sod.ProductID AS id_produto, soh.SalesPersonID AS id_funcionario,
               soh.TerritoryID AS id_territorio, sod.SpecialOfferID AS id_oferta_especial,
               soh.ShipMethodID AS id_metodo_envio, sod.OrderQty AS quantidade_pedido, sod.UnitPrice AS preco_unitario,
               sod.UnitPriceDiscount AS desconto_preco_unitario, sod.LineTotal AS total_linha,
               soh.TaxAmt * (sod.LineTotal / NULLIF(soh.SubTotal, 0)) AS valor_imposto,
               soh.Freight * (sod.LineTotal / NULLIF(soh.SubTotal, 0)) AS frete,
               CASE WHEN soh.ModifiedDate > sod.ModifiedDate THEN soh.ModifiedDate ELSE sod.ModifiedDate END AS data_modificacao
        FROM Sales.SalesOrderDetail sod
        JOIN Sales.SalesOrderHeader soh ON soh.SalesOrderID = sod.SalesOrderID
        WHERE sod.ModifiedDate > :watermark OR soh.ModifiedDate > :watermark
    """,
}


def extract_to_staging(table_name: str, full_load: bool) -> tuple[int, datetime | None]:
    src_engine, dw_engine = get_engines()
    watermark = get_watermark(table_name, full_load)
    log.info(f"[EXTRACT] {table_name}: extraindo registros com ModifiedDate > {watermark}")

    df = pd.read_sql(text(EXTRACT_QUERIES[table_name]), src_engine, params={"watermark": watermark})
    if df.empty:
        log.info(f"[EXTRACT] {table_name}: nenhum registro novo/alterado.")
        return 0, None

    # Mantém uma cópia intermediária compactada para reduzir espaço em disco.
    # O arquivo é lido novamente antes da carga na área de staging.
    EXTRACT_DIR.mkdir(parents=True, exist_ok=True)
    arquivo = EXTRACT_DIR / f"{table_name}_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}.csv.gz"
    df.to_csv(arquivo, index=False, compression="gzip", encoding="utf-8")
    colunas_data = [c for c in df.columns if c.startswith("data_")]
    df = pd.read_csv(arquivo, compression="gzip", parse_dates=colunas_data, encoding="utf-8")
    log.info(f"[EXTRACT] arquivo compactado gerado: {arquivo.name} ({arquivo.stat().st_size} bytes)")

    # Limpa a staging em uma transação e usa a Engine no pandas.to_sql.
    # Passar uma Connection SQLAlchemy diretamente ao pandas pode causar
    # AttributeError: 'Connection' object has no attribute 'cursor'.
    with dw_engine.begin() as conn:
        conn.execute(text(f"TRUNCATE TABLE stg.{table_name}"))

    df.to_sql(
        table_name,
        con=dw_engine,
        schema="stg",
        if_exists="append",
        index=False,
        method="multi",
        chunksize=1000,
    )

    new_watermark = df["data_modificacao"].max()
    log.info(f"[EXTRACT] {table_name}: {len(df)} linhas -> stg.{table_name} (novo watermark {new_watermark})")
    return len(df), new_watermark

def load_dim_scd2(
    table: str,
    pk_col: str,
    bk_col: str,
    attr_cols: list[str],
    stg_table: str,
):
    """Aplica SCD Tipo 2 usando explicitamente a chave substituta da dimensão."""
    _, dw_engine = get_engines()
    with dw_engine.begin() as conn:
        staged = pd.read_sql(text(f"SELECT * FROM stg.{stg_table}"), conn)
        if staged.empty:
            return 0

        # Uma dimensão deve receber apenas uma linha por chave natural nesta execução.
        # JOINs de origem podem produzir duplicidades; mantém a alteração mais recente.
        staged["data_modificacao"] = pd.to_datetime(staged["data_modificacao"], errors="coerce")
        staged = (staged.sort_values("data_modificacao")
                         .drop_duplicates(subset=[bk_col], keep="last"))
        n_changed = 0

        for _, r in staged.iterrows():
            novo_hash = row_hash(*[r[c] for c in attr_cols])
            data_alteracao = pd.to_datetime(r["data_modificacao"]).date()

            current = conn.execute(
                text(
                    f"SELECT {pk_col}, hash_linha "
                    f"FROM {table} "
                    f"WHERE {bk_col} = :bk AND eh_vigente = TRUE"
                ),
                {"bk": r[bk_col]},
            ).fetchone()

            if current is None:
                conn.execute(
                    text(
                        f"INSERT INTO {table} "
                        f"({bk_col}, {', '.join(attr_cols)}, hash_linha, data_efetiva) "
                        f"VALUES (:bk, {', '.join(f':{c}' for c in attr_cols)}, :h, :eff)"
                    ),
                    {
                        **{c: r[c] for c in attr_cols},
                        "bk": r[bk_col],
                        "h": novo_hash,
                        "eff": datetime(1900, 1, 1).date(),
                    },
                )
                n_changed += 1

            elif current.hash_linha != novo_hash:
                chave_substituta = current[0]
                data_efetiva = max(data_alteracao, datetime(1900, 1, 1).date())
                atual = conn.execute(
                    text(f"SELECT data_efetiva FROM {table} WHERE {pk_col} = :k"),
                    {"k": chave_substituta},
                ).fetchone()

                if atual and atual[0] >= data_efetiva:
                    # Evita violar UNIQUE(chave natural, data_efetiva) em alterações
                    # ocorridas no mesmo dia ou com data anterior à versão vigente.
                    sets = ", ".join([f"{c} = :{c}" for c in attr_cols])
                    conn.execute(
                        text(f"UPDATE {table} SET {sets}, hash_linha = :h WHERE {pk_col} = :k"),
                        {**{c: r[c] for c in attr_cols}, "h": novo_hash, "k": chave_substituta},
                    )
                else:
                    conn.execute(
                        text(f"UPDATE {table} SET data_fim = :d, eh_vigente = FALSE WHERE {pk_col} = :k"),
                        {"d": data_efetiva, "k": chave_substituta},
                    )
                    conn.execute(
                        text(
                            f"INSERT INTO {table} "
                            f"({bk_col}, {', '.join(attr_cols)}, hash_linha, data_efetiva) "
                            f"VALUES (:bk, {', '.join(f':{c}' for c in attr_cols)}, :h, :eff)"
                        ),
                        {**{c: r[c] for c in attr_cols}, "bk": r[bk_col], "h": novo_hash, "eff": data_efetiva},
                    )
                n_changed += 1

        return n_changed

def load_dim_scd1(table: str, bk_col: str, attr_cols: list[str], stg_table: str):
    """Aplica SCD Tipo 1 (UPSERT) para dimensões de baixa volatilidade."""
    _, dw_engine = get_engines()
    with dw_engine.begin() as conn:
        staged = pd.read_sql(text(f"SELECT * FROM stg.{stg_table}"), conn)
        if staged.empty:
            return 0
        set_clause = ", ".join([f"{c} = EXCLUDED.{c}" for c in attr_cols])
        cols = ", ".join([bk_col] + attr_cols)
        vals_placeholder = ", ".join([f":{c}" for c in [bk_col] + attr_cols])
        for _, r in staged.iterrows():
            conn.execute(
                text(
                    f"INSERT INTO {table} ({cols}) VALUES ({vals_placeholder}) "
                    f"ON CONFLICT ({bk_col}) DO UPDATE SET {set_clause}"
                ),
                {c: r[c] for c in [bk_col] + attr_cols},
            )
        return len(staged)

def load_fact_sales():
    _, dw_engine = get_engines()
    with dw_engine.begin() as conn:
        staged = pd.read_sql(text("SELECT * FROM stg.detalhe_pedido_venda"), conn)
        if staged.empty:
            return 0

        insert_sql = text(
            """
            INSERT INTO dw.fato_vendas (
                chave_data_pedido, chave_data_envio, chave_data_vencimento, chave_cliente, chave_produto,
                chave_vendedor, chave_territorio, chave_promocao, chave_metodo_envio,
                numero_pedido_venda, numero_linha_pedido, id_detalhe_pedido,
                quantidade_pedido, preco_unitario, desconto_preco_unitario, valor_desconto, total_linha,
                custo_padrao, valor_imposto, frete, data_modificacao_origem
            )
            SELECT
                TO_CHAR(CAST(:data_pedido AS date), 'YYYYMMDD')::int,
                CASE WHEN :data_envio IS NULL THEN NULL ELSE TO_CHAR(CAST(:data_envio AS date), 'YYYYMMDD')::int END,
                CASE WHEN :data_vencimento IS NULL THEN NULL ELSE TO_CHAR(CAST(:data_vencimento AS date), 'YYYYMMDD')::int END,
                COALESCE((SELECT chave_cliente FROM dw.dim_cliente
                          WHERE id_cliente = :id_cliente
                            AND data_efetiva <= CAST(:data_pedido AS date)
                            AND data_fim > CAST(:data_pedido AS date)), -1),
                COALESCE((SELECT chave_produto FROM dw.dim_produto
                          WHERE id_produto = :id_produto
                            AND data_efetiva <= CAST(:data_pedido AS date)
                            AND data_fim > CAST(:data_pedido AS date)), -1),
                COALESCE((SELECT chave_vendedor FROM dw.dim_vendedor
                          WHERE id_funcionario = :id_funcionario
                            AND data_efetiva <= CAST(:data_pedido AS date)
                            AND data_fim > CAST(:data_pedido AS date)), -1),
                COALESCE((SELECT chave_territorio FROM dw.dim_territorio
                          WHERE id_territorio = :id_territorio), -1),
                COALESCE((SELECT chave_promocao FROM dw.dim_promocao
                          WHERE id_oferta_especial = :id_oferta_especial), -1),
                COALESCE((SELECT chave_metodo_envio FROM dw.dim_metodo_envio
                          WHERE id_metodo_envio = :id_metodo_envio), -1),
                :numero_pedido_venda, :numero_linha_pedido, :id_detalhe_pedido,
                :quantidade_pedido, :preco_unitario, :desconto_preco_unitario,
                (:preco_unitario * :quantidade_pedido * :desconto_preco_unitario),
                 :total_linha, (SELECT custo_padrao FROM dw.dim_produto
                              WHERE id_produto = :id_produto
                                AND data_efetiva <= CAST(:data_pedido AS date)
                                AND data_fim > CAST(:data_pedido AS date)
                              ORDER BY data_efetiva DESC LIMIT 1),
                :valor_imposto, :frete, :data_modificacao
            ON CONFLICT (id_detalhe_pedido) DO UPDATE SET
                quantidade_pedido = EXCLUDED.quantidade_pedido,
                preco_unitario = EXCLUDED.preco_unitario,
                desconto_preco_unitario = EXCLUDED.desconto_preco_unitario,
                valor_desconto = EXCLUDED.valor_desconto,
                total_linha = EXCLUDED.total_linha,
                valor_imposto = EXCLUDED.valor_imposto,
                frete = EXCLUDED.frete,
                data_modificacao_origem = EXCLUDED.data_modificacao_origem,
                marca_tempo_carregamento = now()
            """
        )
        for _, r in staged.iterrows():
            conn.execute(insert_sql, r.to_dict())
        return len(staged)
        
DIM_JOBS = [
    dict(name="cliente", table="dw.dim_cliente", pk="chave_cliente", bk="id_cliente",
         attrs=["nome_cliente", "tipo_cliente", "cidade", "estado_provincia", "pais_regiao", "codigo_postal"],
         scd_type=2),
    dict(name="produto", table="dw.dim_produto", pk="chave_produto", bk="id_produto",
         attrs=["nome_produto", "numero_produto", "cor", "tamanho", "nome_subcategoria",
                "nome_categoria", "custo_padrao", "preco_tabela"], scd_type=2),
    dict(name="vendedor", table="dw.dim_vendedor", pk="chave_vendedor", bk="id_funcionario",
         attrs=["nome_completo", "cargo"], scd_type=2),
    dict(name="territorio", table="dw.dim_territorio", bk="id_territorio",
         attrs=["nome_territorio", "codigo_pais_regiao", "grupo_territorio"], scd_type=1),
    dict(name="oferta_especial", table="dw.dim_promocao", bk="id_oferta_especial",
         attrs=["descricao", "percentual_desconto", "tipo_promocao", "categoria_promocao",
                "data_inicio", "data_fim"], scd_type=1),
    dict(name="metodo_envio", table="dw.dim_metodo_envio", bk="id_metodo_envio",
         attrs=["nome", "base_envio", "taxa_envio"], scd_type=1),
]


def run(full_load: bool = False):
    get_engines()  # Credenciais vêm de Admin > Connections no Airflow.
    log.info("========== INÍCIO DA ETL INCREMENTAL - AdventureWorks DW ==========")

    watermarks = {}
    for job in DIM_JOBS:
        rows, wm = extract_to_staging(job["name"], full_load)
        watermarks[job["name"]] = (rows, wm)

    fact_rows, fact_wm = extract_to_staging("detalhe_pedido_venda", full_load)
    watermarks["detalhe_pedido_venda"] = (fact_rows, fact_wm)

    for job in DIM_JOBS:
        rows, wm = watermarks[job["name"]]
        if rows == 0:
            continue
        if job["scd_type"] == 2:
            n = load_dim_scd2(job["table"], job["pk"], job["bk"], job["attrs"], job["name"])
        else:
            n = load_dim_scd1(job["table"], job["bk"], job["attrs"], job["name"])
        log.info(f"[LOAD DIM] {job['table']}: {n} linhas aplicadas (SCD{job['scd_type']})")
        set_watermark(job["name"], wm, "SUCCESS", rows)
        log_step("etl_incremental", f"load_dim_{job['name']}", "SUCCESS", n)

    rows, wm = watermarks["detalhe_pedido_venda"]
    if rows > 0:
        n = load_fact_sales()
        log.info(f"[LOAD FACT] dw.fato_vendas: {n} linhas processadas (upsert)")
        set_watermark("detalhe_pedido_venda", wm, "SUCCESS", rows)
        log_step("etl_incremental", "load_fato_vendas", "SUCCESS", n)

    log.info("========== FIM DA ETL INCREMENTAL ==========")

