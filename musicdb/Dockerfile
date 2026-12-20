FROM python:3.12-alpine

WORKDIR /app
COPY musicdb_server.py bridge_lib.py schema.sql ./

ENV MUSICDB_HOME=/srv/musicdb \
    MUSICDB_PORT=8691
VOLUME ["/srv/musicdb"]
EXPOSE 8691

HEALTHCHECK --interval=60s --timeout=5s --start-period=15s \
  CMD wget -qO- http://127.0.0.1:8691/health >/dev/null || exit 1

CMD ["python", "-u", "musicdb_server.py"]
