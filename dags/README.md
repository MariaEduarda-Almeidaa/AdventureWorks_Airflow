# DAGs AdventureWorks

- `adventureworks_carga_inicial`: execução manual para popular o calendário e executar a carga completa inicial. Tarefas: `popular_dimensao_calendario >> carga_completa_dimensoes_e_fato`.
- `adventureworks_etl_incremental`: execução diária (`@daily`) em três tarefas encadeadas: `extrair_para_staging >> carregar_dimensoes >> carregar_fato_vendas`.

As conexões são cadastradas na interface do Airflow em **Admin → Connections**, com os IDs `adventureworks_sqlserver` e `adventureworks_postgres`. Os passos estão na seção 9 do `README.md` da raiz do projeto.

## Fluxo da DAG incremental

1. **`extrair_para_staging`**: consulta o SQL Server apenas com registros cujo `ModifiedDate` é posterior à marca d'água de cada entidade, grava arquivos CSV compactados em GZIP e carrega as tabelas do schema `stg`.
2. **`carregar_dimensoes`**: aplica SCD Tipo 2 (cliente, produto e vendedor) e SCD Tipo 1 (território, promoção e método de envio). A marca d'água de cada dimensão só avança depois da carga correspondente.
3. **`carregar_fato_vendas`**: associa os itens de pedido às chaves substitutas, respeitando a vigência das dimensões SCD2 na data do pedido, e executa UPSERT por `id_detalhe_pedido`. A marca d'água da fato só avança após o sucesso da carga.

Cada etapa registra status e quantidade de linhas em `ctrl.log_etl`, e as marcas d'água ficam em `ctrl.marca_agua_etl`.
