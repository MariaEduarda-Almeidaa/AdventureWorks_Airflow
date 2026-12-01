# Banco de origem SQL Server no Docker

Coloque o backup licenciado `AdventureWorks2016.bak` em `sqlserver/Backup/`. Ao executar `docker compose up`, o serviço `sqlserver-restore` aguarda o SQL Server ficar pronto e restaura o banco automaticamente antes da inicialização do Airflow.

O script `docker/sqlserver/restore-adventureworks.sh` verifica se o banco já existe. Se existir, não o sobrescreve; se não existir, restaura o backup. O backup deve conter os nomes lógicos `AdventureWorks2016_Data` e `AdventureWorks2016_Log`, que foram usados no script.

O arquivo `.bak` não é criado pelo script nem incluído automaticamente pelo Docker: obtenha uma cópia autorizada e coloque-a no caminho indicado. O volume `sqlserver_data` mantém o banco restaurado entre reinicializações. `docker compose down -v` apaga esse volume; depois disso, o próximo `docker compose up` restaura o backup novamente.
