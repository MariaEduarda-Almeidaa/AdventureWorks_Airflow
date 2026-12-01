# AdventureWorks --- ETL, Data Warehouse e Airflow

Projeto acadêmico de Engenharia/Business Intelligence utilizando a base
**AdventureWorks2016**. O ambiente executa os bancos de dados em
containers Docker, orquestra os processos ETL pelo Apache Airflow e
disponibiliza os dados tratados em um Data Warehouse PostgreSQL para
consultas e análises no Power BI.

## 1. Tecnologias

-   Docker e Docker Compose
-   Microsoft SQL Server 2022 --- banco de origem `AdventureWorks2016`
-   PostgreSQL --- Data Warehouse `adventureworks_dw`
-   Apache Airflow 3.4.0 --- orquestração dos processos
-   Python, Pandas e SQLAlchemy --- extração e transformação
-   Power BI Desktop --- análise e visualização

## 2. Arquitetura geral

``` text
SQL Server (AdventureWorks2016)
             |
             | Extração
             v
       Apache Airflow
             |
             | Transformação e carga
             v
PostgreSQL (adventureworks_dw)
  |          |           |
 stg        dw          ctrl
 staging  dimensões,   controle do
          fatos e      ETL / marcas
          consultas    d'água
             |
             v
         Power BI
```

O projeto utiliza um modelo dimensional em esquema estrela, com tabelas
de dimensões e tabela fato de vendas. A camada `stg` recebe dados de
preparação, a camada `dw` contém as tabelas do Data Warehouse e a camada
`ctrl` mantém informações de controle do ETL, incluindo marcas d'água
para a carga incremental.

## 3. Pré-requisitos

-   Windows 10/11
-   Docker Desktop instalado e em execução
-   Docker Compose disponível pelo comando `docker compose`
-   PowerShell
-   Arquivo de backup `AdventureWorks2016.bak` no diretório
    `sqlserver/Backup/`
-   Arquivo `.env` configurado na raiz do projeto

> O backup do SQL Server deve estar presente no caminho esperado pelo
> serviço de restauração. Não remova os volumes Docker, pois eles
> armazenam os bancos de dados.

## 4. Configuração das variáveis

O arquivo `.env` deve conter somente as configurações e credenciais do
Airflow, por exemplo:

``` env
AIRFLOW_USER=aluno
AIRFLOW_ADMIN_PASSWORD=COLOQUE_SUA_SENHA_DO_AIRFLOW
AIRFLOW_SECRET_KEY=COLOQUE_UMA_CHAVE_LONGA
AIRFLOW_FERNET_KEY=
```

As senhas dos bancos **não são armazenadas no `.env`**. Elas são
informadas temporariamente no PowerShell antes de iniciar os serviços.

Abra o PowerShell na pasta que contém o `docker-compose.yml` e informe
as senhas que já foram utilizadas para inicializar os volumes
existentes:

``` powershell
$env:SQLSERVER_SA_PASSWORD = Read-Host "Senha original do SQL Server"
$env:POSTGRES_PASSWORD = Read-Host "Senha original do PostgreSQL"
$env:DW_USER_PASSWORD = Read-Host "Senha original do usuario DW"
```

Use as credenciais atuais dos bancos. Não informe senhas novas para
volumes que já existem: alterar a variável no Compose não altera
automaticamente a senha gravada dentro do banco.

As variáveis acima ficam disponíveis somente na sessão atual do
PowerShell. Se fechar essa janela e abrir outra, será necessário
informá-las novamente antes de iniciar o projeto.

## 5. Iniciar o ambiente

Depois de configurar as variáveis no PowerShell, execute:

``` powershell
docker compose up -d
```

Para verificar os containers:

``` powershell
docker compose ps -a
```

Para acompanhar os logs:

``` powershell
docker compose logs -f
```

A inicialização inclui os serviços de banco de dados, a restauração do
backup quando necessária e a inicialização do banco de metadados do
Airflow. Aguarde os serviços ficarem saudáveis antes de executar os
DAGs.

## 6. Acessar os serviços

  Serviço      Endereço
  ------------ -----------------------
  Airflow      http://localhost:8080
  SQL Server   `localhost:1433`
  PostgreSQL   `localhost:5432`

Entre no Airflow com o usuário e a senha definidos em `AIRFLOW_USER` e
`AIRFLOW_ADMIN_PASSWORD` no `.env`.

## 7. Conexões do Airflow

As tarefas de ETL utilizam conexões cadastradas no Airflow, em vez de
deixar as credenciais dos bancos diretamente no código Python.

No Airflow, acesse **Administração → Connections** e confira as
conexões:

  -------------------------------------------------------------------------------------------------
  Connection ID                Banco         Host dentro               Porta Database/Schema
                                             do Docker                       
  ---------------------------- ------------- ------------- ----------------- ----------------------
  `adventureworks_sqlserver`   SQL Server    `sqlserver`                1433 `AdventureWorks2016`

  `adventureworks_postgres`    PostgreSQL    `postgres`                 5432 `adventureworks_dw`
  -------------------------------------------------------------------------------------------------

Preencha login, senha e os demais campos conforme as credenciais
configuradas no ambiente. Para SQL Server, utilize o driver ODBC 18 e
configure a opção de confiança do certificado conforme a conexão já
utilizada pelo projeto.

## 8. DAGs e execução dos processos

O projeto contém processos de carga inicial e incremental:

-   `adventureworks_carga_inicial`: realiza a carga inicial das
    dimensões e da tabela fato.
-   `adventureworks_etl_incremental`: executa a extração, transformação
    e carga incremental, utilizando as marcas d'água armazenadas no
    PostgreSQL.

No painel do Airflow:

1.  Acesse **DAGs**.
2.  Verifique se as conexões estão configuradas corretamente.
3.  Despause o DAG, caso esteja pausado.
4.  Execute a carga inicial na primeira execução do ambiente, se o Data
    Warehouse ainda não estiver populado.
5.  Depois da carga inicial, utilize o DAG incremental nas execuções
    seguintes.
6.  Consulte os logs das tarefas para verificar o resultado.

Não execute novamente uma carga inicial sem necessidade. A carga
incremental foi criada para processar alterações posteriores com base no
controle de extração.

## 9. Data Warehouse e Power BI

O banco de destino é `adventureworks_dw`, no PostgreSQL. As tabelas
analíticas ficam no schema `dw`; as estruturas de preparação ficam em
`stg`; e os controles de execução ficam em `ctrl`.

Para conectar o Power BI Desktop:

1.  Selecione **Obter dados → Banco de dados PostgreSQL**.
2.  Informe servidor `localhost:5432`.
3.  Informe o banco `adventureworks_dw`.
4.  Autentique-se com um usuário PostgreSQL autorizado a consultar o
    schema `dw`.
5.  Selecione as dimensões, a tabela fato e/ou as views disponibilizadas
    pelo projeto.
6.  Confira os relacionamentos e atualize os dados antes de analisar os
    indicadores.

O Power BI é uma ferramenta de consumo e visualização. Os processos de
extração, transformação e carga são executados pelo Airflow.

## 10. Encerrar o ambiente

Para parar e remover os containers e a rede do Compose, mantendo os
volumes dos bancos:

``` powershell
docker compose down
```

As senhas dos bancos não precisam ser informadas para esse comando na
configuração atual.

**Importante:** não utilize `docker compose down -v` para o encerramento
normal. A opção `-v` remove os volumes e pode apagar os dados
persistidos do SQL Server, PostgreSQL e logs do Airflow.

Para iniciar novamente em outra sessão do PowerShell, informe as três
variáveis de senha da seção 4 e execute `docker compose up -d`.

## 11. Diagnóstico rápido

### SQL Server apresenta `Login failed for user 'sa'`

A senha informada ao serviço de restauração não corresponde à senha
atualmente gravada no volume do SQL Server. Informe a senha original
correta em `SQLSERVER_SA_PASSWORD`.

### Serviço `sqlserver-restore` encerra com erro

Confira se o arquivo `sqlserver/Backup/AdventureWorks2016.bak` existe e
se a senha original do SQL Server foi informada corretamente. Consulte:

``` powershell
docker compose logs --tail 100 sqlserver
docker compose logs --tail 100 sqlserver-restore
```

### Airflow não inicia

Verifique se PostgreSQL e SQL Server estão saudáveis, se as três senhas
temporárias correspondem às credenciais atuais e se as conexões do
Airflow estão configuradas. Consulte:

``` powershell
docker compose logs --tail 100 airflow-init
docker compose logs --tail 100 airflow-api-server
```

### Verificar o estado dos containers

``` powershell
docker compose ps -a
```

## 12. Cuidados importantes

-   Não compartilhe o arquivo `.env` com senhas reais.
-   Não coloque senhas dos bancos no código Python ou em arquivos
    versionados.
-   Não apague os volumes Docker durante o uso normal do projeto.
-   Utilize as senhas originais associadas aos volumes já existentes.
-   Execute primeiro a carga inicial e depois as cargas incrementais.
-   Confira os logs do Airflow para validar cada execução.
