FROM python:3.12-alpine

WORKDIR /app
COPY gigs_server.py schema.sql ./

ENV GIGS_HOME=/srv/gigs \
    GIGS_PORT=8692
VOLUME ["/srv/gigs"]
EXPOSE 8692

HEALTHCHECK --interval=60s --timeout=5s --start-period=20s \
  CMD wget -qO- http://127.0.0.1:8692/gigs/status >/dev/null || exit 1

CMD ["python", "-u", "gigs_server.py"]
