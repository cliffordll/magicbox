ARG KUBECTL_IMAGE=registry.k8s.io/kubectl:v1.34.1
ARG PYTHON_IMAGE=python:3.12-slim

FROM ${KUBECTL_IMAGE} AS kubectl
FROM ${PYTHON_IMAGE}

COPY --from=kubectl /bin/kubectl /usr/local/bin/kubectl
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN python -m pip install --no-cache-dir . \
    && mkdir -p /app/data \
    && chown -R 10001:10001 /app

USER 10001:10001
ENV MBOX_MONITOR_HOST=0.0.0.0 \
    MBOX_MONITOR_PORT=8070 \
    MBOX_MONITOR_DATABASE_PATH=/app/data/mboxmonitor.db
EXPOSE 8070
ENTRYPOINT ["mboxmonitor"]
