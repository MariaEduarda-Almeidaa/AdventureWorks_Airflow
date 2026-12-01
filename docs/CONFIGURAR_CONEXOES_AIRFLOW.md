# Configuração das conexões no Apache Airflow

## Onde ficam as credenciais usadas pelo ETL

As conexões do processo ETL com SQL Server e PostgreSQL são cadastradas exclusivamente na interface do Apache Airflow, em **Admin → Connections**. O código Python recupera os dados com `BaseHook.get_connection()` usando os IDs `adventureworks_sqlserver` e `adventureworks_postgres`. O ETL não lê usuário ou senha dos bancos de arquivos `.env`.

## Inicialização local dos containers (sem Docker Secrets)

1. Na pasta `aw_dw_project`, copie `.env.docker.example` para `.env`.
2. No `.env`, configure somente o acesso ao Airflow (`AIRFLOW_USER`, `AIRFLOW_ADMIN_PASSWORD`) e suas chaves internas. Não coloque senhas dos bancos nesse arquivo.
3. Antes de executar `docker compose`, informe `SQLSERVER_SA_PASSWORD`, `POSTGRES_PASSWORD` e `DW_USER_PASSWORD` como variáveis temporárias na janela atual do PowerShell; o procedimento está em `README_DOCKER_AIRFLOW.md`. Para evitar problemas na URL interna do Airflow, use letras, números e `_` em `POSTGRES_PASSWORD` (sem `@`, `:`, `/`, `?` ou `#`).
4. Execute `docker compose up -d --build` na mesma janela do PowerShell.

As variáveis temporárias são utilizadas pelo Docker para inicializar os serviços e criar os usuários locais; elas não ficam gravadas no arquivo `.env`. As credenciais efetivamente usadas pelo ETL são cadastradas nas Connections da interface do Airflow. O arquivo `.env` é local e está excluído do Git.

> Segurança: esta alternativa não usa Docker Secrets. As senhas são fornecidas temporariamente ao processo do Docker; não as salve em arquivos versionados ou scripts. Em um ambiente de produção, prefira um gerenciador de segredos.

## Cadastrar a conexão SQL Server

No Airflow, abra **Admin → Connections → +** e preencha:

- Connection Id: `adventureworks_sqlserver`
- Connection Type: `Microsoft SQL Server` (ou `Generic`, se esse tipo não estiver disponível)
- Host: `sqlserver`
- Schema: `AdventureWorks2016`
- Login: `sa`
- Password: o valor informado para `SQLSERVER_SA_PASSWORD` no PowerShell
- Port: `1433`
- Extra (JSON), se necessário:

```json
{"driver": "ODBC Driver 18 for SQL Server", "TrustServerCertificate": "yes"}
```

## Cadastrar a conexão PostgreSQL

Crie outra conexão com:

- Connection Id: `adventureworks_postgres`
- Connection Type: `Postgres`
- Host: `postgres`
- Schema: `adventureworks_dw`
- Login: `dw_user`
- Password: o valor informado para `DW_USER_PASSWORD` no PowerShell
- Port: `5432`

Salve as duas conexões. Elas devem estar disponíveis antes de executar as DAGs.

## Executar

1. Acesse `http://localhost:8080` e entre com o usuário definido em `AIRFLOW_USER` (padrão `aluno`) e `AIRFLOW_ADMIN_PASSWORD`.
2. Confirme as duas Connections em **Admin → Connections**.
3. Execute primeiro `adventureworks_carga_inicial`.
4. Depois, execute `adventureworks_etl_incremental`.
5. Em caso de falha, abra a DAG, selecione a tarefa com erro e consulte **Log**.

## Como o código utiliza as conexões

O módulo `etl/etl_incremental.py` chama `BaseHook.get_connection()` para os IDs `adventureworks_sqlserver` e `adventureworks_postgres`. O SQLAlchemy cria os engines usando os campos recuperados do Airflow. Não há credenciais do ETL escritas no código Python.

## Observação sobre volumes existentes

Os scripts em `/docker-entrypoint-initdb.d` do PostgreSQL são executados somente quando o volume `postgres_data` é criado pela primeira vez. Se o volume já existir de uma execução anterior, alterar as variáveis no `.env` não troca automaticamente as senhas já gravadas no banco. Não execute `docker compose down -v` sem ter certeza de que pode apagar os dados persistidos.
