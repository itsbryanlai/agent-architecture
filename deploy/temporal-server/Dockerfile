# One Temporal server process (all four services) with Postgres as its store. Private only: no
# public domain. The two tags are the same version, because the schema must match the server.
FROM temporalio/admin-tools:1.32.4 AS tools

FROM temporalio/server:1.32.4
USER root
RUN apk add --no-cache postgresql16-client
COPY --from=tools /usr/local/bin/temporal /usr/local/bin/temporal-sql-tool /usr/local/bin/
COPY prepare.sh start.sh /etc/temporal/
COPY dynamicconfig.yaml /etc/temporal/config/dynamicconfig/docker.yaml
USER temporal
CMD ["/bin/sh", "/etc/temporal/start.sh"]
