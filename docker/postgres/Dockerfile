FROM postgres:16
COPY 01-init.sh /docker-entrypoint-initdb.d/01-init.sh
RUN chmod 0755 /docker-entrypoint-initdb.d/01-init.sh
