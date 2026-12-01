# Continuidade ETL + Dashboard

Este pacote une o trabalho de Engenharia de Dados (AdventureWorks OLTP → ETL incremental → PostgreSQL Star Schema) ao projeto de KPIs e dashboard no Power BI.

## O que foi integrado
- Mantida a estrutura original `dw.fato_vendas` + dimensões no PostgreSQL.
- Adicionada `sql/03_view_powerbi.sql`, uma view de consumo que reúne fatos e descrições das dimensões.
- Adicionadas medidas DAX e proposta de páginas em `bi_powerbi/medidas_dax.md`.
- Adicionado guia de conexão Power BI em `bi_powerbi/CONEXAO_POWER_BI.md`.
- Adicionada DAG de exemplo em `dags/adventureworks_etl_dag.py` para orquestrar a rotina incremental existente.

## Fluxo final
AdventureWorks2016 (SQL Server) → ETL Python incremental → PostgreSQL (`adventureworks_dw`) → view `dw.vw_powerbi_vendas` → Power BI.

## Ordem recomendada
1. Criar o banco e aplicar `sql/01_ddl_dw_postgres.sql`.
2. Cadastrar `adventureworks_sqlserver` e `adventureworks_postgres` em Admin → Connections no Airflow. As credenciais usadas pelo ETL são mantidas nas Connections do Airflow. O arquivo `.env` não contém senhas dos bancos; as senhas de inicialização dos containers são informadas temporariamente no PowerShell.
3. Executar carga inicial completa e calendário, conforme README original.
4. Configurar/rodar Airflow com a DAG adicionada.
5. Executar `sql/03_view_powerbi.sql` no PostgreSQL.
6. Conectar o Power BI à view e criar as medidas DAX.

## Observações importantes
- O banco de destino do ETL é PostgreSQL. O Power BI deve conectar nele, e não diretamente no AdventureWorksDW2022 do projeto anterior.
- A view é apenas uma camada de consumo. O modelo persistido no PostgreSQL continua Star Schema.
- A DAG adicionada é um ponto de integração e precisa ser colocada na pasta `dags` do ambiente Airflow; configure `AW_PROJECT_ROOT` para o caminho real do projeto.
- O arquivo `.pbix` não é gerado automaticamente por este pacote: ele deve ser salvo pelo Power BI Desktop após a conexão, validação dos tipos e montagem das páginas.
- O ETL existente foi preservado. Antes da entrega acadêmica, valide a execução completa e incremental no seu ambiente e registre prints reais das DAGs.


## Infraestrutura Docker/Airflow atualizada

A execução recomendada agora está documentada em `README_DOCKER_AIRFLOW.md`. SQL Server, PostgreSQL e Airflow sobem via Docker Compose; o Airflow executa a carga inicial e agenda a incremental. As extrações intermediárias são armazenadas em arquivos GZIP (`.csv.gz`) antes da carga na staging.
