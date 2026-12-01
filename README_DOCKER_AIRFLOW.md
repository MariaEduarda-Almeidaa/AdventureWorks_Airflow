# Execução integrada com Docker, Apache Airflow e arquivos compactados

## Arquitetura

- SQL Server 2022: origem AdventureWorks2016 (container `sqlserver`).
- PostgreSQL 16: Data Warehouse Star Schema (`postgres`). O DDL e a view para Power BI são aplicados na primeira inicialização do volume.
- Apache Airflow 3.4.0: API Server, scheduler, DAG processor e triggerer em containers; orquestra a carga inicial e as cargas incrementais. A interface web é a interface web do Airflow 3.4.0; tema/cores podem variar conforme as preferências do navegador/instalação.
- ETL Python: extrai os dados, gera arquivos intermediários `.csv.gz` (GZIP), relê os arquivos compactados e carrega a staging e o DW.
- Power BI Desktop: conecta ao PostgreSQL em `localhost:5432`, banco `adventureworks_dw`, view `dw.vw_powerbi_vendas`.

## Pré-requisitos

Docker Desktop com Docker Compose, pelo menos 8 GB de RAM disponíveis (recomendado), e backup AdventureWorks2016 `.bak` obtido de fonte autorizada.

## 1. Preparar configurações

No PowerShell, na pasta `aw_dw_project`:

```powershell
Copy-Item .env.docker.example .env
notepad .env
```

Configure no `.env` somente o usuário/senha de acesso ao Airflow e suas chaves internas. Não coloque nele senhas do SQL Server nem do PostgreSQL. O Compose ainda precisa dessas senhas para inicializar os containers; informe-as como variáveis temporárias do processo PowerShell:

```powershell
function Set-ComposeSecret($name, $prompt) {
    $secure = Read-Host $prompt -AsSecureString
    $pointer = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secure)
    try {
        [Environment]::SetEnvironmentVariable(
            $name,
            [Runtime.InteropServices.Marshal]::PtrToStringBSTR($pointer),
            "Process"
        )
    }
    finally {
        [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($pointer)
    }
}

Set-ComposeSecret "SQLSERVER_SA_PASSWORD" "Senha do usuario sa do SQL Server"
Set-ComposeSecret "POSTGRES_PASSWORD" "Senha do usuario postgres (metadados Airflow)"
Set-ComposeSecret "DW_USER_PASSWORD" "Senha do usuario dw_user"
```

Esses valores ficam disponíveis aos comandos executados nessa janela do PowerShell; ao abrir outra janela, informe-os novamente antes de executar comandos `docker compose`. Use para `POSTGRES_PASSWORD` uma senha composta por letras, números e `_` (sem `@`, `:`, `/`, `?` ou `#`), pois ela é usada na URL interna do Airflow.

As credenciais que o ETL usa para acessar os bancos não são definidas no código nem no `.env`: cadastre-as exclusivamente em **Airflow → Admin → Connections**, conforme `docs/CONFIGURAR_CONEXOES_AIRFLOW.md`. O `.env` é local, está no `.gitignore` e não deve ser enviado ao GitHub.

Coloque `AdventureWorks2016.bak` em `sqlserver/Backup/`. O serviço `sqlserver-restore` restaura automaticamente o banco na primeira inicialização, antes do Airflow; detalhes em `sqlserver/README.md`.

## 2. Subir todos os serviços

```powershell
docker compose up -d --build
```

Acompanhar os serviços:

```powershell
docker compose ps
docker compose logs -f airflow-scheduler
```

Para confirmar que as duas DAGs foram reconhecidas pelo Airflow:

```powershell
docker compose exec airflow-scheduler airflow dags list
```

Se uma DAG não aparecer, consulte erros de importação:

```powershell
docker compose logs --tail=200 airflow-scheduler
```

Airflow: http://localhost:8080 (usuário definido em `AIRFLOW_USER`; senha definida em `AIRFLOW_ADMIN_PASSWORD`).

PostgreSQL para o ETL: host `postgres`, porta `5432`, banco `adventureworks_dw`, usuário `dw_user`; cadastre na Connection `adventureworks_postgres` a mesma senha informada para `DW_USER_PASSWORD` no PowerShell.

SQL Server: host `sqlserver` dentro do Airflow, porta `1433`, usuário `sa`; cadastre na Connection `adventureworks_sqlserver` a mesma senha informada para `SQLSERVER_SA_PASSWORD` no PowerShell. Para conexões feitas diretamente no Windows, use `localhost:1433`.

## 3. Executar a primeira carga pelo Airflow

1. Confirme que o banco `AdventureWorks2016` foi restaurado no SQL Server.
2. Abra o Airflow e habilite/execute manualmente `adventureworks_carga_inicial`.
3. Aguarde as tarefas `popular_dimensao_calendario` e `carga_completa_dimensoes_e_fato` concluírem.
4. Habilite `adventureworks_etl_incremental` para as execuções diárias.

O Airflow é o orquestrador. Não é necessário executar o ETL manualmente pelo terminal. A versão 3.4.0 usa API Server, Scheduler, DAG Processor e Triggerer; o banco de metadados fica isolado em `airflow_metadata_v3`, preservando o banco antigo de metadados.

## 4. Compactação dos dados

Cada extração não vazia gera um arquivo `data/extracts/<entidade>_<data>.csv.gz`. O ETL relê esse arquivo GZIP antes de inserir os dados na staging PostgreSQL. Assim, os dados intermediários ficam compactados em disco. A pasta `data/extracts` é persistida no diretório do projeto; monitore o espaço e arquive/remova arquivos antigos conforme a política do trabalho.

## 5. Power BI

No Power BI Desktop, use Obter Dados > PostgreSQL:
- Servidor: `localhost:5432`
- Banco de dados: `adventureworks_dw`
- Modo: Importação (recomendado para o trabalho)
- Objeto: `dw.vw_powerbi_vendas`

Depois crie/importe as medidas DAX documentadas em `bi_powerbi/medidas_dax.md` e monte as páginas descritas em `bi_powerbi/blueprint_dashboard.md`.

## Observações importantes

- O `LocalExecutor` acessa a API de execução pelo endereço interno `http://airflow-api-server:8080/execution/`. Scheduler e API Server também precisam compartilhar a chave JWT: o Compose configura `AIRFLOW__API_AUTH__JWT_SECRET` com a chave estável `AIRFLOW_SECRET_KEY` do `.env`. Se a tarefa mostrar `Connection refused` ou `Invalid auth token`, recrie os serviços do Airflow após conferir essas configurações; não é necessário apagar os volumes.
- O backup `.bak` não é distribuído neste ZIP; ele deve ser obtido separadamente e colocado em `sqlserver/backup/`.
- O PostgreSQL executa os scripts de inicialização somente quando o volume `postgres_data` é criado pela primeira vez. Se o volume já existir, alterar as variáveis no `.env` não muda automaticamente as senhas dos usuários existentes. Não remova os volumes sem backup.
- Se a ETL falhar com `must be owner of table cliente` em uma instalação com volume antigo, aplique a migração uma vez como `postgres` (não como `dw_user`) e depois reexecute a tarefa:

  ```powershell
  docker compose exec -T postgres psql -U postgres -d adventureworks_dw -c "ALTER TABLE stg.cliente ADD COLUMN IF NOT EXISTS nome_cliente VARCHAR(150);"
  ```

  A coluna já está no DDL de instalações novas. A ETL não deve executar alterações de schema usando a conexão de carga `dw_user`.
- As credenciais dos bancos são cadastradas em Admin → Connections no Airflow, conforme `docs/CONFIGURAR_CONEXOES_AIRFLOW.md`.
- Esta entrega fornece a estrutura Docker/Airflow e não representa uma execução validada no computador do usuário. Teste a restauração do backup e a primeira carga no ambiente local.


## Configurar as conexões pela interface

Depois de iniciar o Airflow, cadastre `adventureworks_sqlserver` e `adventureworks_postgres` em **Admin → Connections**. Use Connection Type `Generic`; os hosts dentro do Docker são `sqlserver` e `postgres`. Consulte `docs/CONFIGURAR_CONEXOES_AIRFLOW.md` para todos os campos. O ETL utiliza as Connections cadastradas no Airflow; as senhas de bancos não ficam no `.env`.
