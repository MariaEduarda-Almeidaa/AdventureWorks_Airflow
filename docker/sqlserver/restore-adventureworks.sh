#!/usr/bin/env bash
set -Eeuo pipefail

sqlcmd=/opt/mssql-tools18/bin/sqlcmd
backup=/var/opt/mssql/backup/AdventureWorks2016.bak

if [[ ! -r "$backup" ]]; then
    echo "AdventureWorks backup not found: $backup" >&2
    exit 1
fi

ready=false
for attempt in $(seq 1 60); do
    if "$sqlcmd" -S sqlserver -U sa -P "$MSSQL_SA_PASSWORD" -C -b -Q "SELECT 1" >/dev/null 2>&1; then
        ready=true
        break
    fi
    sleep 2
done

if [[ "$ready" != true ]]; then
    echo "SQL Server did not become ready within 120 seconds." >&2
    exit 1
fi

"$sqlcmd" -S sqlserver -U sa -P "$MSSQL_SA_PASSWORD" -C -b -Q "
SET NOCOUNT ON;
IF DB_ID(N'AdventureWorks2016') IS NOT NULL
BEGIN
    PRINT N'AdventureWorks2016 already exists; skipping restore.';
    RETURN;
END;

RESTORE DATABASE [AdventureWorks2016]
FROM DISK = N'$backup'
WITH MOVE N'AdventureWorks2016_Data'
         TO N'/var/opt/mssql/data/AdventureWorks2016_Data.mdf',
     MOVE N'AdventureWorks2016_Log'
         TO N'/var/opt/mssql/data/AdventureWorks2016_Log.ldf',
     RECOVERY;
"
