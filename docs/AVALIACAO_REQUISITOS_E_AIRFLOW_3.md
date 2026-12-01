# Avaliação dos requisitos e atualização do Apache Airflow

## Resultado da inspeção do código-fonte recebido

| Requisito do enunciado | Evidência encontrada | Situação |
|---|---|---|
| Avaliar OLTP AdventureWorks | Consultas de extração sobre Sales, Production, Person, Purchasing e HumanResources | Parcial: a documentação descreve o OLTP, mas a análise crítica deve estar explícita no artigo |
| 10 indicadores | `sql/02_kpis_queries.sql` contém dez consultas identificadas | Atendido no código; validar resultados e interpretação no artigo |
| Star Schema | `dw.fato_vendas` ligada a `dim_data`, `dim_cliente`, `dim_produto`, `dim_vendedor`, `dim_territorio`, `dim_promocao` e `dim_metodo_envio` | Atendido |
| Granularidade | Uma linha por `SalesOrderDetailID` (item de pedido) | Atendido |
| Dicionário de dados | `docs/dicionario_dados.md` | Atendido, revisar consistência de nomes/tipos |
| Diagrama estrela | `diagrams/star_schema.png` e `.puml` | Atendido |
| PostgreSQL | DDL em `sql/01_ddl_dw_postgres.sql`, schemas `dw`, `stg`, `ctrl` | Atendido |
| ETL Airflow | Duas DAGs Python | Atendido após atualização |
| Incremental | Watermarks `ModifiedDate`, staging, SCD 1/2 e UPSERT da fato | Implementado; exige teste de alteração real e auditoria de watermark |
| SQL dos indicadores | `sql/02_kpis_queries.sql` | Atendido no código; o artigo deve mostrar execução e resultados reais |
| Repositório GitHub | README aponta URL de exemplo/placeholder no artigo | Pendente: inserir URL publicada real |
| Evidências | Capturas Graph/Grid e logs de execução ainda dependem do ambiente | Pendente |
| Artigo máximo 10 páginas | DOCX fornecido | Conferir paginação final após atualizar imagens e resultados |

## Alterações nesta versão

- Imagem Docker atualizada para `apache/airflow:3.4.0-python3.11`.
- Airflow 3 usa `api-server` no lugar do antigo `webserver`.
- Incluídos `scheduler`, `dag-processor` e `triggerer`.
- Configurado FAB Auth Manager para autenticação com usuário administrativo.
- Instalação do provider FAB e dependências respeitando constraints oficiais do Airflow 3.4.0.
- DAG incremental dividida em três tasks: `extrair_para_staging` → `carregar_dimensoes` → `carregar_fato_vendas`.
- DAG inicial separa `popular_dimensao_calendario` e `carga_completa_dimensoes_e_fato`.
- Watermarks das dimensões e da fato são confirmados somente após a carga correspondente terminar.

## Procedimento de atualização

1. Faça backup do projeto e preserve `.env` e os volumes Docker.
2. Atualize os arquivos do projeto.
4. Esta configuração cria `airflow_metadata_v3` separadamente; o banco antigo `airflow_metadata` permanece preservado e não sofre migração. As execuções antigas e Connections não são transferidas automaticamente.
5. Execute `docker compose build airflow-init airflow-api-server airflow-scheduler airflow-dag-processor airflow-triggerer`.
6. Execute `docker compose up airflow-init` e confira o log de criação/migração do novo banco.
7. Depois execute `docker compose up -d`.
8. Recrie as Connections `adventureworks_sqlserver` e `adventureworks_postgres` na UI Airflow 3, usando `docs/CONFIGURAR_CONEXOES_AIRFLOW.md`.
9. Confira `docker compose ps`, `docker compose exec airflow-scheduler airflow version` e `airflow dags list`.
10. Teste primeiro em cópia/ambiente de homologação antes de executar DAGs contra o DW de produção acadêmico.

**Importante:** a UI Airflow 3 começa com banco de metadados limpo. As Connections antigas ficam no banco `airflow_metadata` e devem ser recriadas na nova UI. O banco OLTP e o DW não são apagados por essa configuração.

**Limite da validação:** os arquivos foram inspecionados e ajustados, mas a execução dos containers, migração do banco de metadados e testes ponta a ponta exigem o Docker do computador onde o projeto será executado. Não considerar a atualização validada até todas as tarefas ficarem verdes e o teste incremental comprovar a atualização de um registro sem duplicação.
