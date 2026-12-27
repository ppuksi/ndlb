FROM python:3.12-alpine

WORKDIR /app
# The bridge is bridge.py + the ndlb/ package (split at S1). Both must be in the build
# context; docker fails the build with `stat /ndlb: no such file or directory` otherwise.
COPY bridge.py panel.user.js ./
# COPY ndlb ./ndlb: a plain `COPY ndlb/ ...` copies the CONTENTS of the dir, which put the
# package files directly in /app and the container died with ModuleNotFoundError: ndlb (S6 deploy)
COPY ndlb ./ndlb

ENV STATE_DIR=/state \
    LISTEN_PORT=8687 \
    LISTEN_HOST=0.0.0.0
VOLUME ["/state"]
EXPOSE 8687

HEALTHCHECK --interval=60s --timeout=5s --start-period=10s \
  CMD wget -qO- http://127.0.0.1:8687/status >/dev/null || exit 1

CMD ["python", "-u", "bridge.py"]
