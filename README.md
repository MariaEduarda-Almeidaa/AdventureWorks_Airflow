# AdventureWorks | ETL, Data Warehouse e Airflow

Projeto acadêmico de Engenharia de Dados e Business Intelligence que utiliza a base **AdventureWorks2016** para construir um fluxo de ETL, armazenar os dados em um **Data Warehouse PostgreSQL** e disponibilizar consultas analíticas (KPIs) para exploração no SQL e no Power BI.

> **Importante:** este README considera a estrutura e os arquivos presentes neste repositório. O backup `AdventureWorks2016.bak` não é distribuído junto com o projeto e precisa ser obtido separadamente.

---

## Sumário

- [1. Visão geral](#1-visão-geral)
- [2. Tecnologias](#2-tecnologias)
- [3. Arquitetura](#3-arquitetura)
- [4. Modelo dimensional](#4-modelo-dimensional)
- [5. Estrutura de pastas](#5-estrutura-de-pastas)
- [6. Pré-requisitos](#6-pré-requisitos)
- [7. Preparação do ambiente](#7-preparação-do-ambiente)
- [8. Inicialização dos containers](#8-inicialização-dos-containers)
- [9. Configuração das conexões no Airflow](#9-configuração-das-conexões-no-airflow)
- [10. Execução das DAGs](#10-execução-das-dags)
- [11. Verificação dos dados carregados](#11-verificação-dos-dados-carregados)
- [12. Executar e consultar os 10 KPIs](#12-executar-e-consultar-os-10-kpis)
- [13. Consultar logs e marcas d'água](#13-consultar-logs-e-marcas-dágua)
- [14. Integração com Power BI](#14-integração-com-power-bi)
- [15. Comandos úteis do Docker](#15-comandos-úteis-do-docker)
- [16. Solução de problemas](#16-solução-de-problemas)
- [17. Segurança e cuidados](#17-segurança-e-cuidados)

---

## 1. Visão geral

O objetivo é transformar dados transacionais de vendas da AdventureWorks em uma estrutura dimensional voltada à análise histórica. O projeto realiza:

1. Extração de dados do SQL Server (AdventureWorks2016).
2. Preparação de arquivos intermediários CSV compactados em GZIP.
3. Carga na área de staging do PostgreSQL.
4. Tratamento das dimensões com estratégias SCD.
5. Carga/atualização da tabela fato.
6. Registro de marcas d'água e logs de execução.
7. Disponibilização de consultas SQL para dez indicadores de negócio.

A primeira execução deve ser feita pela DAG de **carga inicial**. Depois dela, a DAG **incremental** processa dados novos ou modificados.

## 2. Tecnologias

| Tecnologia | Utilização |
|---|---|
| Docker Compose | Inicialização e comunicação dos serviços em containers |
| Microsoft SQL Server 2022 | Banco transacional de origem |
| AdventureWorks2016 | Base de dados de vendas utilizada como fonte |
| PostgreSQL | Banco de destino do Data Warehouse |
| Apache Airflow 3.4.0 | Orquestração das DAGs e acompanhamento das execuções |
| Python | Implementação das rotinas ETL |
| Pandas | Preparação e manipulação dos dados |
| SQLAlchemy | Conexão e operações nos bancos |
| SQL | Modelagem dimensional e consultas dos KPIs |
| Power BI Desktop | Consumo e visualização dos dados |

## 3. Arquitetura

```text
       SQL Server 2022
       AdventureWorks2016
               |
               | Extração por ModifiedDate
               v
        Apache Airflow 3.4.0
               |
               v
        Python + Pandas
      arquivos CSV compactados
             (.csv.gz)
               |
               v
       PostgreSQL - adventureworks_dw
        +---------+---------+
        |         |         |
       stg        dw       ctrl
    Staging   Dimensões   Watermarks
              e Fato      e Logs
        |         |
        +---------+
               |
               v
       Consultas SQL / Power BI
```

O PostgreSQL possui três schemas principais:

- **`stg`**: área temporária de preparação dos dados extraídos.
- **`dw`**: tabelas dimensionais, tabela fato e view de consumo.
- **`ctrl`**: controle da execução ETL, incluindo marcas d'água e logs.

## 4. Modelo dimensional

O Data Warehouse utiliza um **esquema estrela**, composto por uma tabela fato central e sete dimensões.

### Tabela fato

`dw.fato_vendas`

A granularidade é **uma linha por item/detalhe de pedido de venda**, proveniente de `Sales.SalesOrderDetail`.

Principais medidas e atributos:

- `quantidade_pedido`
- `preco_unitario`
- `valor_desconto`
- `total_linha`
- `custo_padrao`
- `valor_imposto`
- `frete`
- `numero_pedido_venda`
- `id_detalhe_pedido`

### Dimensões

| Dimensão | Finalidade | Estratégia |
|---|---|---|
| `dw.dim_data` | Datas do pedido, envio e vencimento | SCD Tipo 0 |
| `dw.dim_cliente` | Informações de clientes | SCD Tipo 2 |
| `dw.dim_produto` | Produtos, categorias e subcategorias | SCD Tipo 2 |
| `dw.dim_vendedor` | Informações de vendedores | SCD Tipo 2 |
| `dw.dim_territorio` | Territórios de venda | SCD Tipo 1 |
| `dw.dim_promocao` | Ofertas e promoções | SCD Tipo 1 |
| `dw.dim_metodo_envio` | Métodos de envio | SCD Tipo 1 |

A dimensão data é utilizada em três papéis na fato:

- `chave_data_pedido`
- `chave_data_envio`
- `chave_data_vencimento`

Nas dimensões SCD Tipo 2, o histórico é mantido por campos como `data_efetiva`, `data_fim`, `eh_vigente` e `hash_linha`. A chave substituta `-1` é utilizada para representar registros desconhecidos/não localizados.

## 5. Estrutura de pastas

```text
aw_dw_project/
├── dags/
│   ├── adventureworks_carga_inicial_dag.py
│   ├── adventureworks_etl_dag.py
│   └── README.md
├── data/
│   └── extracts/                 # Arquivos intermediários CSV.GZ
├── diagrams/
│   ├── star_schema.png
│   ├── star_schema.puml
│   └── gen_diagram.py
├── docker/
│   ├── airflow/
│   ├── postgres/
│   └── sqlserver/
├── docs/
│   ├── CONFIGURAR_CONEXOES_AIRFLOW.md
│   ├── AVALIACAO_REQUISITOS_E_AIRFLOW_3.md
│   └── dicionario_dados.md
├── etl/
│   ├── etl_incremental.py
│   ├── load_dim_date.py
│   └── requirements.txt
├── bi_powerbi/
│   ├── CONEXAO_POWER_BI.md
│   ├── medidas_dax.md
│   └── blueprint_dashboard.md
├── sql/
│   ├── 01_ddl_dw_postgres.sql
│   ├── 02_kpis_queries.sql
│   └── 03_view_powerbi.sql
├── sqlserver/
│   └── Backup/                    # Colocar AdventureWorks2016.bak aqui
├── .env.docker.example
├── docker-compose.yml
└── README.md
```

## 6. Pré-requisitos

- Windows 10 ou 11.
- Docker Desktop instalado e em execução.
- Docker Compose v2 (`docker compose`).
- PowerShell.
- Pelo menos 8 GB de RAM disponíveis para os containers (recomendado).
- Backup `AdventureWorks2016.bak`, obtido separadamente.

Verifique a instalação:

```powershell
docker --version
docker compose version
```

## 7. Preparação do ambiente

### 7.1 Obter o projeto

Clone o repositório ou extraia os arquivos do projeto. Abra o PowerShell na pasta `aw_dw_project`, onde está o arquivo `docker-compose.yml`.

### 7.2 Colocar o backup do SQL Server

Crie, se necessário, a pasta:

```powershell
New-Item -ItemType Directory -Force .\sqlserver\Backup
```

Copie o arquivo `AdventureWorks2016.bak` para:

```text
sqlserver/Backup/AdventureWorks2016.bak
```

O backup não está incluído no repositório. O serviço `sqlserver-restore` utiliza esse arquivo para restaurar a base de origem.

### 7.3 Criar o arquivo .env

```powershell
Copy-Item .env.docker.example .env
notepad .env
```

O `.env` deve conter as configurações do usuário administrador e as chaves internas do Airflow. Exemplo:

```env
AIRFLOW_USER=aluno
AIRFLOW_ADMIN_PASSWORD=DefinaUmaSenhaForte
AIRFLOW_SECRET_KEY=DefinaUmaChaveLongaEAleatoria
AIRFLOW_FERNET_KEY=
```

Gere uma chave longa e aleatória para `AIRFLOW_SECRET_KEY`. Não publique o `.env`.

### 7.4 Informar as senhas dos bancos no PowerShell

O Compose precisa receber temporariamente três senhas: SQL Server, PostgreSQL de metadados do Airflow e usuário do Data Warehouse.

Na mesma janela do PowerShell em que os comandos Docker serão executados:

```powershell
$env:SQLSERVER_SA_PASSWORD = Read-Host "Senha do usuario sa do SQL Server"
$env:POSTGRES_PASSWORD = Read-Host "Senha do usuario postgres"
$env:DW_USER_PASSWORD = Read-Host "Senha do usuario dw_user"
```

Informe as senhas correspondentes às credenciais atuais dos volumes. Se for uma instalação nova, escolha senhas fortes e guarde-as com segurança.

**Atenção:** as variáveis ficam disponíveis somente naquela janela do PowerShell. Se abrir outra janela, será necessário informá-las novamente. Para `POSTGRES_PASSWORD`, evite caracteres que possam interferir na URL de conexão interna do Airflow, como `@`, `:`, `/`, `?` e `#`; utilize letras, números e `_`.

As credenciais utilizadas pelo ETL são cadastradas nas conexões do Airflow (seção 9). Não coloque as senhas dos bancos no código Python nem no Git.

## 8. Inicialização dos containers

Na pasta que contém `docker-compose.yml`, execute:

```powershell
docker compose up -d --build
```

Confira os serviços:

```powershell
docker compose ps
```

Acompanhe os logs gerais:

```powershell
docker compose logs -f
```

Para acompanhar serviços específicos:

```powershell
docker compose logs -f sqlserver
docker compose logs -f sqlserver-restore
docker compose logs -f postgres
docker compose logs -f airflow-scheduler
```

Acesse:

| Serviço | Endereço/porta |
|---|---|
| Airflow | http://localhost:8080 |
| SQL Server (acesso pelo Windows) | `localhost:1433` |
| PostgreSQL (acesso pelo Windows) | `localhost:5432` |

No Airflow, utilize `AIRFLOW_USER` e `AIRFLOW_ADMIN_PASSWORD`, definidos no `.env`.

> Na primeira inicialização, aguarde a restauração do SQL Server e a preparação do banco de metadados do Airflow. A restauração depende da presença do arquivo `.bak`.

## 9. Configuração das conexões no Airflow

O ETL recupera as credenciais pelo Airflow Connections. Na interface web, acesse **Admin → Connections** e cadastre as duas conexões abaixo.

### 9.1 SQL Server

| Campo | Valor |
|---|---|
| Connection Id | `adventureworks_sqlserver` |
| Connection Type | `Microsoft SQL Server` (ou `Generic`, se necessário) |
| Host | `sqlserver` |
| Schema | `AdventureWorks2016` |
| Login | `sa` |
| Password | Valor informado em `SQLSERVER_SA_PASSWORD` |
| Port | `1433` |

Se o campo Extra estiver disponível, utilize:

```json
{"driver": "ODBC Driver 18 for SQL Server", "TrustServerCertificate": "yes"}
```

### 9.2 PostgreSQL do Data Warehouse

| Campo | Valor |
|---|---|
| Connection Id | `adventureworks_postgres` |
| Connection Type | `Postgres` |
| Host | `postgres` |
| Schema/Database | `adventureworks_dw` |
| Login | `dw_user` |
| Password | Valor informado em `DW_USER_PASSWORD` |
| Port | `5432` |

Salve as conexões antes de executar as DAGs.

> Dentro da rede Docker, os hosts são `sqlserver` e `postgres`. Não use `localhost` nos campos Host das Connections do Airflow.

Documentação complementar: `docs/CONFIGURAR_CONEXOES_AIRFLOW.md`.

## 10. Execução das DAGs

O projeto possui duas DAGs:

| DAG | Finalidade | Frequência |
|---|---|---|
| `adventureworks_carga_inicial` | Popular calendário e realizar carga completa das dimensões e fato | Manual |
| `adventureworks_etl_incremental` | Extrair alterações, carregar dimensões e atualizar fato | Diária (`@daily`) |

### 10.1 Primeira execução: carga inicial

1. Acesse http://localhost:8080.
2. Abra a página **DAGs**.
3. Localize `adventureworks_carga_inicial`.
4. Verifique se as duas Connections estão configuradas.
5. Despause a DAG, se necessário.
6. Clique em **Trigger DAG**.
7. Aguarde as tarefas ficarem com estado `success`.

A DAG executa as tarefas nesta ordem:

```text
popular_dimensao_calendario
             |
             v
carga_completa_dimensoes_e_fato
```

### 10.2 Execuções seguintes: carga incremental

Depois da carga inicial, utilize:

`adventureworks_etl_incremental`

A DAG está configurada com agendamento diário (`@daily`). Também pode ser disparada manualmente pelo botão **Trigger DAG**.

Fluxo de tarefas:

```text
extrair_para_staging
         |
         v
carregar_dimensoes
         |
         v
carregar_fato_vendas
```

A extração incremental utiliza `ModifiedDate` e as marcas d'água por entidade. As dimensões recebem as regras SCD correspondentes e a tabela fato utiliza UPSERT pela identificação do detalhe do pedido.

### 10.3 Acompanhar uma execução

No Airflow:

1. Clique no nome da DAG.
2. Abra a visualização **Grid** ou **Graph**.
3. Selecione a execução desejada.
4. Clique na tarefa.
5. Abra **Log** para consultar mensagens, quantidade de linhas e erros.

Uma tarefa com estado `success` indica que aquela etapa terminou sem erro reportado pelo Airflow. Para validar o resultado de negócio, confira também as tabelas e os KPIs no PostgreSQL.

## 11. Verificação dos dados carregados

Os comandos abaixo podem ser executados no PowerShell, a partir da pasta do projeto. Eles abrem o `psql` dentro do container PostgreSQL, sem exigir instalação local do PostgreSQL ou do pgAdmin.

### 11.1 Abrir o terminal PostgreSQL

```powershell
docker compose exec postgres psql -U dw_user -d adventureworks_dw
```

Ao entrar no `psql`, execute consultas SQL. Para sair:

```sql
\q
```

### 11.2 Conferir os schemas

```sql
SELECT schema_name
FROM information_schema.schemata
WHERE schema_name IN ('stg', 'dw', 'ctrl')
ORDER BY schema_name;
```

### 11.3 Listar as tabelas do Data Warehouse

```sql
\dt dw.*
```

### 11.4 Conferir a quantidade de registros da fato

```sql
SELECT COUNT(*) AS total_registros
FROM dw.fato_vendas;
```

Na execução documentada durante o desenvolvimento, a tabela fato apresentou **121.317 registros**. Esse número é uma referência daquela execução; a contagem pode mudar após novas cargas ou alterações na base.

### 11.5 Conferir dimensões

```sql
SELECT 'dim_data' AS tabela, COUNT(*) AS registros FROM dw.dim_data
UNION ALL
SELECT 'dim_cliente', COUNT(*) FROM dw.dim_cliente
UNION ALL
SELECT 'dim_produto', COUNT(*) FROM dw.dim_produto
UNION ALL
SELECT 'dim_vendedor', COUNT(*) FROM dw.dim_vendedor
UNION ALL
SELECT 'dim_territorio', COUNT(*) FROM dw.dim_territorio
UNION ALL
SELECT 'dim_promocao', COUNT(*) FROM dw.dim_promocao
UNION ALL
SELECT 'dim_metodo_envio', COUNT(*) FROM dw.dim_metodo_envio
ORDER BY tabela;
```

### 11.6 Verificar possíveis chaves desconhecidas

```sql
SELECT COUNT(*) AS registros_com_produto_desconhecido
FROM dw.fato_vendas
WHERE chave_produto = -1;
```

A chave substituta `-1` é prevista para representar dimensões desconhecidas/não encontradas. A consulta ajuda a monitorar a ocorrência desses registros.

## 12. Executar e consultar os 10 KPIs

As dez consultas estão documentadas no arquivo:

```text
sql/02_kpis_queries.sql
```

### 12.1 Executar o arquivo completo pelo PowerShell

Na pasta raiz do projeto, execute:

```powershell
Get-Content .\sql\02_kpis_queries.sql -Raw |
  docker compose exec -T postgres psql -U dw_user -d adventureworks_dw
```

Esse comando envia o conteúdo do arquivo SQL para o `psql` que está dentro do container PostgreSQL e apresenta os resultados no terminal.

Para salvar a saída em um arquivo de texto:

```powershell
Get-Content .\sql\02_kpis_queries.sql -Raw |
  docker compose exec -T postgres psql -U dw_user -d adventureworks_dw |
  Tee-Object -FilePath .\resultados_kpis_execucao.txt
```

O arquivo `resultados_kpis_execucao.txt` será criado na pasta atual do projeto.

### 12.2 Executar um KPI individual

Para consultar somente um indicador, abra `sql/02_kpis_queries.sql`, copie o bloco SQL desejado e cole no terminal PostgreSQL:

```powershell
docker compose exec postgres psql -U dw_user -d adventureworks_dw
```

Depois de entrar no `psql`, cole a consulta escolhida. Também é possível salvar a consulta em um arquivo `.sql` separado e executar com `psql -f` dentro do container, desde que o arquivo esteja disponível no container; como alternativa, use o envio por pipe mostrado abaixo.

Exemplo de execução de uma consulta individual pelo PowerShell:

```powershell
@'
SELECT
    d.ano,
    d.numero_mes,
    d.nome_mes,
    ROUND(SUM(f.total_linha), 2) AS receita_total
FROM dw.fato_vendas f
JOIN dw.dim_data d ON d.chave_data = f.chave_data_pedido
GROUP BY d.ano, d.numero_mes, d.nome_mes
ORDER BY d.ano, d.numero_mes;
'@ | docker compose exec -T postgres psql -U dw_user -d adventureworks_dw
```

### 12.3 Os dez indicadores implementados

| Nº | KPI | O que apresenta |
|---|---|---|
| 01 | Receita total de vendas | Receita agregada por ano e mês |
| 02 | Ticket médio por pedido | Receita dividida pela quantidade distinta de pedidos, por ano |
| 03 | Quantidade total de itens vendidos | Soma das quantidades por ano e trimestre |
| 04 | Margem de lucro bruta (%) | Receita, custo, lucro bruto e margem por categoria |
| 05 | Taxa de desconto média (%) | Desconto total em relação ao valor bruto dos itens, por ano |
| 06 | Vendas por território | Receita e quantidade de pedidos por grupo/território |
| 07 | Top 10 produtos por receita | Dez produtos com maior receita, incluindo unidades vendidas |
| 08 | Desempenho por vendedor | Receita, pedidos e ticket médio por vendedor |
| 09 | Crescimento mês a mês | Receita mensal e variação percentual em relação ao mês anterior |
| 10 | Lead time médio de envio | Média de dias entre pedido e envio por território |

### 12.4 Consultas rápidas para conferência

**KPI 01 – Receita por mês**

```sql
SELECT d.ano, d.numero_mes, d.nome_mes,
       ROUND(SUM(f.total_linha), 2) AS receita_total
FROM dw.fato_vendas f
JOIN dw.dim_data d ON d.chave_data = f.chave_data_pedido
GROUP BY d.ano, d.numero_mes, d.nome_mes
ORDER BY d.ano, d.numero_mes;
```

**KPI 02 – Ticket médio anual**

```sql
SELECT d.ano,
       ROUND(SUM(f.total_linha) /
             COUNT(DISTINCT f.numero_pedido_venda), 2) AS ticket_medio
FROM dw.fato_vendas f
JOIN dw.dim_data d ON d.chave_data = f.chave_data_pedido
GROUP BY d.ano
ORDER BY d.ano;
```

**KPI 03 – Itens vendidos por trimestre**

```sql
SELECT d.ano, d.trimestre,
       SUM(f.quantidade_pedido) AS itens_vendidos
FROM dw.fato_vendas f
JOIN dw.dim_data d ON d.chave_data = f.chave_data_pedido
GROUP BY d.ano, d.trimestre
ORDER BY d.ano, d.trimestre;
```

**KPI 04 – Margem bruta por categoria**

```sql
SELECT p.nome_categoria,
       ROUND(SUM(f.total_linha), 2) AS receita,
       ROUND(SUM(f.custo_padrao * f.quantidade_pedido), 2) AS custo,
       ROUND(SUM(f.total_linha - f.custo_padrao * f.quantidade_pedido), 2) AS lucro_bruto,
       ROUND(100.0 * SUM(f.total_linha - f.custo_padrao * f.quantidade_pedido)
             / NULLIF(SUM(f.total_linha), 0), 2) AS margem_pct
FROM dw.fato_vendas f
JOIN dw.dim_produto p ON p.chave_produto = f.chave_produto
GROUP BY p.nome_categoria
ORDER BY margem_pct DESC;
```

**KPI 05 – Taxa média de desconto por ano**

```sql
SELECT d.ano,
       ROUND(100.0 * SUM(f.valor_desconto) /
             NULLIF(SUM(f.preco_unitario * f.quantidade_pedido), 0), 2)
             AS taxa_desconto_media_pct
FROM dw.fato_vendas f
JOIN dw.dim_data d ON d.chave_data = f.chave_data_pedido
GROUP BY d.ano
ORDER BY d.ano;
```

**KPI 06 – Vendas por território**

```sql
SELECT t.grupo_territorio, t.nome_territorio,
       ROUND(SUM(f.total_linha), 2) AS receita_total,
       COUNT(DISTINCT f.numero_pedido_venda) AS qtd_pedidos
FROM dw.fato_vendas f
JOIN dw.dim_territorio t ON t.chave_territorio = f.chave_territorio
GROUP BY t.grupo_territorio, t.nome_territorio
ORDER BY receita_total DESC;
```

**KPI 07 – Top 10 produtos por receita**

```sql
SELECT p.nome_produto, p.nome_categoria,
       SUM(f.quantidade_pedido) AS qtd_vendida,
       ROUND(SUM(f.total_linha), 2) AS receita_total
FROM dw.fato_vendas f
JOIN dw.dim_produto p ON p.chave_produto = f.chave_produto
GROUP BY p.nome_produto, p.nome_categoria
ORDER BY receita_total DESC
LIMIT 10;
```

**KPI 08 – Desempenho por vendedor**

```sql
SELECT v.nome_completo, v.cargo,
       ROUND(SUM(f.total_linha), 2) AS receita_total,
       COUNT(DISTINCT f.numero_pedido_venda) AS qtd_pedidos,
       ROUND(SUM(f.total_linha) /
             COUNT(DISTINCT f.numero_pedido_venda), 2) AS ticket_medio
FROM dw.fato_vendas f
JOIN dw.dim_vendedor v ON v.chave_vendedor = f.chave_vendedor
WHERE v.chave_vendedor <> -1
GROUP BY v.nome_completo, v.cargo
ORDER BY receita_total DESC;
```

**KPI 09 – Crescimento mês a mês**

```sql
WITH vendas_mes AS (
    SELECT d.ano, d.numero_mes, SUM(f.total_linha) AS receita_mes
    FROM dw.fato_vendas f
    JOIN dw.dim_data d ON d.chave_data = f.chave_data_pedido
    GROUP BY d.ano, d.numero_mes
)
SELECT ano, numero_mes,
       ROUND(receita_mes, 2) AS receita_mes,
       ROUND(100.0 * (receita_mes -
             LAG(receita_mes) OVER (ORDER BY ano, numero_mes)) /
             NULLIF(LAG(receita_mes) OVER (ORDER BY ano, numero_mes), 0), 2)
             AS crescimento_mom_pct
FROM vendas_mes
ORDER BY ano, numero_mes;
```

**KPI 10 – Lead time médio de envio**

```sql
SELECT t.nome_territorio,
       ROUND(AVG(env.data_completa - ped.data_completa), 2)
             AS lead_time_medio_dias
FROM dw.fato_vendas f
JOIN dw.dim_data ped ON ped.chave_data = f.chave_data_pedido
JOIN dw.dim_data env ON env.chave_data = f.chave_data_envio
JOIN dw.dim_territorio t ON t.chave_territorio = f.chave_territorio
WHERE f.chave_data_envio IS NOT NULL
GROUP BY t.nome_territorio
ORDER BY lead_time_medio_dias;
```

> As consultas acima reproduzem a lógica do arquivo `sql/02_kpis_queries.sql`. Se o arquivo SQL for atualizado, mantenha este README sincronizado com a versão executada no projeto.

## 13. Consultar logs e marcas d'água

O schema `ctrl` armazena informações para acompanhar a execução incremental.

### 13.1 Consultar marcas d'água

```sql
SELECT *
FROM ctrl.marca_agua_etl
ORDER BY 1;
```

As marcas d'água registram o ponto de modificação utilizado como referência para a próxima extração de cada entidade.

### 13.2 Consultar histórico de execução

```sql
SELECT *
FROM ctrl.log_etl
ORDER BY 1 DESC
LIMIT 50;
```

A tabela de log permite verificar etapas, status e quantidade de registros processados, conforme os campos definidos no DDL do projeto.

### 13.3 Consultar os logs de uma DAG pelo Docker

```powershell
docker compose logs --tail=200 airflow-scheduler
```

Para consultar logs de um container específico:

```powershell
docker compose logs --tail=200 airflow-api-server
```

O detalhe de cada task também pode ser consultado na interface do Airflow em **DAG → execução → task → Log**.

## 14. Integração com Power BI

O projeto inclui documentação de integração e view para consumo analítico.

No Power BI Desktop:

1. Selecione **Obter dados**.
2. Escolha **Banco de dados PostgreSQL**.
3. Servidor: `localhost:5432`.
4. Banco de dados: `adventureworks_dw`.
5. Utilize um usuário com permissão de leitura no schema `dw`.
6. Selecione a view `dw.vw_powerbi_vendas` (quando criada pela inicialização do banco).
7. Carregue os dados e desenvolva os visuais.

Materiais de apoio:

- `bi_powerbi/CONEXAO_POWER_BI.md`
- `bi_powerbi/medidas_dax.md`
- `bi_powerbi/blueprint_dashboard.md`

A view de Power BI é criada pelo script `sql/03_view_powerbi.sql` na inicialização do volume PostgreSQL. Em volumes que já existiam antes da inclusão/alteração desse script, a inicialização automática não é repetida; nesse caso, aplique o script manualmente com um usuário autorizado.

## 15. Comandos úteis do Docker

| Ação | Comando |
|---|---|
| Subir e construir serviços | `docker compose up -d --build` |
| Ver containers | `docker compose ps` |
| Ver todos os containers, inclusive encerrados | `docker compose ps -a` |
| Logs gerais | `docker compose logs -f` |
| Logs do scheduler | `docker compose logs -f airflow-scheduler` |
| Reiniciar serviços | `docker compose restart` |
| Parar e remover containers/rede | `docker compose down` |
| Abrir PostgreSQL | `docker compose exec postgres psql -U dw_user -d adventureworks_dw` |
| Listar DAGs reconhecidas | `docker compose exec airflow-scheduler airflow dags list` |

Para listar as DAGs pelo terminal:

```powershell
docker compose exec airflow-scheduler airflow dags list
```

Para consultar erros recentes de importação das DAGs:

```powershell
docker compose logs --tail=200 airflow-dag-processor
docker compose logs --tail=200 airflow-scheduler
```

### Encerrar o ambiente

```powershell
docker compose down
```

Esse comando remove os containers e a rede, mas mantém os volumes de dados.

**Não utilize `docker compose down -v` como procedimento normal.** A opção `-v` remove os volumes e pode apagar os bancos e os dados persistidos.

Para iniciar novamente depois de encerrar os containers, abra o PowerShell na pasta do projeto, informe novamente as três variáveis de senha e execute `docker compose up -d`.

## 16. Solução de problemas

### 16.1 DAG não aparece no Airflow

Confira a listagem:

```powershell
docker compose exec airflow-scheduler airflow dags list
```

Consulte os logs do processador de DAGs:

```powershell
docker compose logs --tail=200 airflow-dag-processor
```

Verifique se os arquivos `.py` estão na pasta `dags/` e se não há erro de importação.

### 16.2 Falha de conexão com SQL Server

- Confirme que o container `sqlserver` está ativo.
- Confira se a base `AdventureWorks2016` foi restaurada.
- Confirme Host `sqlserver`, porta `1433` e a senha cadastrada na Connection `adventureworks_sqlserver`.
- Consulte:

```powershell
docker compose logs --tail=150 sqlserver
docker compose logs --tail=150 sqlserver-restore
```

### 16.3 Falha de conexão com PostgreSQL

- Confirme que o container `postgres` está saudável.
- Confira o banco `adventureworks_dw`.
- Verifique Host `postgres`, porta `5432`, usuário `dw_user` e a senha da Connection `adventureworks_postgres`.
- Consulte:

```powershell
docker compose logs --tail=150 postgres
```

### 16.4 `permission denied` no PostgreSQL

Confirme que a DAG utiliza a Connection `adventureworks_postgres` com o usuário `dw_user` e que os grants do banco foram aplicados. Não execute o ETL com usuário sem as permissões necessárias nas tabelas de staging e DW.

### 16.5 Alterei uma senha, mas o container continua rejeitando

As variáveis de ambiente usadas na inicialização não alteram automaticamente senhas já persistidas em volumes existentes. Informe a senha atualmente cadastrada no banco ou realize uma alteração controlada diretamente no banco, preservando os dados.

### 16.6 Arquivo `.bak` não encontrado

Confirme o caminho e o nome:

```text
sqlserver/Backup/AdventureWorks2016.bak
```

O arquivo deve estar na pasta compartilhada com o container SQL Server antes da restauração.

### 16.7 Consulta KPI não encontra tabela ou schema

Confirme que a carga inicial foi concluída e que o Data Warehouse foi criado:

```sql
SELECT schema_name
FROM information_schema.schemata
WHERE schema_name IN ('stg', 'dw', 'ctrl');
```

Depois confira as tabelas:

```sql
\dt dw.*
```

## 17. Segurança e cuidados

- Não envie arquivos `.env` com credenciais reais ao GitHub.
- Não escreva senhas nos scripts Python ou nos arquivos SQL.
- Cadastre as credenciais do ETL nas Connections do Airflow.
- Não compartilhe credenciais administrativas.
- Não remova volumes Docker sem backup.
- Preserve o arquivo `.bak` em local apropriado e respeite os termos de uso da base.
- Após uma carga, confira tanto o estado das tasks no Airflow quanto os registros no PostgreSQL.
- Execute a carga inicial antes da incremental em um ambiente recém-criado.

---

## Documentação complementar

- `docs/CONFIGURAR_CONEXOES_AIRFLOW.md` — configuração detalhada das conexões.
- `docs/dicionario_dados.md` — descrição das entidades e atributos.
- `docs/AVALIACAO_REQUISITOS_E_AIRFLOW_3.md` — avaliação e detalhes técnicos do Airflow.
- `sql/01_ddl_dw_postgres.sql` — criação do modelo dimensional e estruturas de controle.
- `sql/02_kpis_queries.sql` — consultas dos dez KPIs.
- `sql/03_view_powerbi.sql` — view para integração com Power BI.
- `bi_powerbi/` — documentação de conexão, medidas DAX e proposta de dashboard.

## Autor(a)

Projeto acadêmico desenvolvido para a disciplina **Projeto de Análise e Fluxo de Dados – OLAP e ETL**, do Centro Universitário Salesiano (Unisales).

