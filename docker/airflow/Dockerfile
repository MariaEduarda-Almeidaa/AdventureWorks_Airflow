
FROM apache/airflow:3.4.0-python3.11

USER root

# Dependências do sistema e driver ODBC da Microsoft
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        curl \
        ca-certificates \
        gnupg \
        unixodbc \
        unixodbc-dev \
    && install -d /etc/apt/keyrings \
    && curl -fsSL https://packages.microsoft.com/keys/microsoft.asc \
        | gpg --dearmor -o /etc/apt/keyrings/microsoft.gpg \
    && chmod a+r /etc/apt/keyrings/microsoft.gpg \
    && echo "deb [arch=amd64 signed-by=/etc/apt/keyrings/microsoft.gpg] https://packages.microsoft.com/debian/12/prod bookworm main" \
        > /etc/apt/sources.list.d/mssql-release.list \
    && apt-get update \
    && ACCEPT_EULA=Y apt-get install -y msodbcsql18 \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# Airflow 3.4.0 e dependências principais
RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.11.txt" \
    "apache-airflow==3.4.0" \
    apache-airflow-providers-fab \
    pandas \
    SQLAlchemy \
    psycopg2-binary \
    pyodbc \
    python-dotenv

# Provider específico para Microsoft SQL Server
# Instalado separadamente para respeitar as recomendações do Airflow
RUN pip install --no-cache-dir \
    "apache-airflow-providers-microsoft-mssql==4.7.2"
