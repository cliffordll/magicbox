FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/app/.venv/bin:$PATH"

WORKDIR /app

ARG INSTALL_PROCPS=false
RUN if [ ${INSTALL_PROCPS} = true ]; then \
      apt-get update \
      && apt-get install -y --no-install-recommends procps \
      && rm -rf /var/lib/apt/lists/*; \
    fi

COPY --from=ghcr.io/astral-sh/uv:0.11.7 /uv /uvx /bin/
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project

COPY src ./src

# 仅用于开发和测试：
# 镜像包含 Mock Agent，以便直接进行集成测试。
# 生产镜像必须替换为真实 Agent，并通过 MBOX_MANAGER_RUNTIME_SPECS
# 注册受信 Runtime Spec，配置真实 Agent 在容器内的启动路径、参数和环境变量。
COPY mock ./mock

RUN uv sync --frozen --no-dev

EXPOSE 8080

CMD ["mboxmgr"]
