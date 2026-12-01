# DAGs AdventureWorks

- `adventureworks_carga_inicial`: execução manual para popular calendário e executar a carga completa inicial.
- `adventureworks_etl_incremental`: execução diária incremental.

As conexões são cadastradas na interface do Airflow em **Admin → Connections**. Consulte `docs/CONFIGURAR_CONEXOES_AIRFLOW.md`. O ETL recupera as conexões pelos IDs `adventureworks_sqlserver` e `adventureworks_postgres`.

O DAG incremental chama a rotina Python que extrai, compacta os arquivos intermediários em GZIP, carrega staging, aplica as dimensões e atualiza a fato. A rotina é uma única task de ETL no Airflow; a decomposição em tasks menores pode ser uma evolução futura.
