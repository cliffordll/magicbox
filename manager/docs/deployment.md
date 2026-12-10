# Manager 部署与联调

除非特别说明，命令从 `manager/` 执行。

## 文档索引

1. [本地 Nginx](#本地-nginx)
2. [开发镜像](#开发镜像)
3. [构建生产镜像](#构建生产镜像)
4. [Kubernetes 参考清单](#kubernetes-参考清单)
5. [真实 Runtime E2E](#真实-runtime-e2e)
6. [发布与回滚记录](#发布与回滚记录)

## 本地 Nginx

将 Nginx 放到 PATH，按 [快速开始](../README.md#快速开始) 启动 Manager。Windows 和
Linux 使用同一个本地启动脚本。

```bash
uv run python scripts/start-nginx-local.py --test
uv run python scripts/start-nginx-local.py --foreground
```

不带参数启动后台进程。使用 `--signal reload` 重载、`--signal quit` 优雅退出，
或 `--signal stop` 立即停止。脚本根据 [配置模板](../nginx/nginx.conf.template) 生成
工作区中的 `nginx/nginx.conf`，日志和 PID 也写在同一工作区。需要自定义
`MBOX_MANAGER_WORKSPACE` 时，Manager 和 Nginx 使用同一个目录。

Nginx 默认监听 `127.0.0.1:8090`，入口为
`/agents/{agent_id}/runtimes/{runtime_id}/`。Nginx 直接转发 Runtime 的业务请求，
`/internal/**` 对外返回 404。设置 `MBOX_MANAGER_IDAM_UPSTREAM` 可配置
`/api/idam/` 的 HTTP 上游。

## 开发镜像

```bash
docker build -t mboxmgr:acceptance .
docker build -f nginx/Dockerfile -t mboxmgr-nginx:acceptance .
kubectl -n <worker-namespace> apply -f deploy/kubernetes/acceptance.yaml
```

运行请确保集群节点可获取两个镜像。单独构建自定义 Agent UI 的 Worker Nginx 镜像时，
提供包含 `/usr/share/nginx/html/dist/` 静态产物的基础镜像：

```bash
docker build -f nginx/Dockerfile.worker --build-arg AGENT_UI_IMAGE=registry.example.com/mbox/agent-ui:1.0.0 -t mboxmgr-nginx:1.0.0 .
```

自定义 UI 通过 Runtime URL 前缀加载资源和访问业务 API。

## 构建生产镜像

### 为什么必须使用组合镜像

MagicBox Manager 通过操作系统子进程启动 Agent Process。Kubernetes 同一 Pod 中的不同
容器默认不共享根文件系统，因此 Manager 不能执行另一个容器镜像里的 Agent 程序。
生产运行镜像必须同时包含：

- `mboxmgr` 和 `mmctl`；
- 真实 Agent Process 及其固定依赖；
- Runtime Spec 中声明的稳定绝对命令路径；
- Python Runtime 使用 `venv` 时所需的 `python -m venv` 能力。

### 创建构建目录

[开发镜像](#开发镜像)用于运行 Mock Agent。真实 Agent 的组合镜像可在单独的构建目录制作：

```text
build-mbox-mgr/
├── Dockerfile
├── manager/                 # 从 MagicBox 复制
└── integration/
    └── start-agent.sh       # 真实 Agent 的启动适配器
```

下面的 Dockerfile 以含真实 Agent 的 Linux 镜像为基础，安装 MagicBox Manager 到独立 Python
环境。示例要求基础镜像提供 Python 3.12 和 `venv`。构建时只复制 Manager 的打包文件、
源码和启动适配器。

```dockerfile
ARG AGENT_IMAGE
FROM ${AGENT_IMAGE}

USER 0:0
WORKDIR /opt/mbox/manager

COPY --from=ghcr.io/astral-sh/uv:0.11.7 /uv /usr/local/bin/uv
COPY manager/pyproject.toml manager/uv.lock manager/README.md ./
COPY manager/src ./src

ENV UV_PROJECT_ENVIRONMENT=/opt/mbox/venv
RUN python -c 'import sys; assert sys.version_info[:2] == (3, 12), sys.version' \
    && uv sync --frozen --no-dev --no-editable --python "$(command -v python)" \
    && mkdir -p /var/lib/mboxmgr /etc/mboxmgr

COPY integration/start-agent.sh /opt/agent/start.sh
RUN chmod 0755 /opt/agent/start.sh

ENV PATH="/opt/mbox/venv/bin:${PATH}" \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    MBOX_MANAGER_HOST=0.0.0.0 \
    MBOX_MANAGER_PORT=8080 \
    MBOX_MANAGER_WORKSPACE=/var/lib/mboxmgr \
    MBOX_MANAGER_RUNTIME_SPECS=/etc/mboxmgr/runtime-specs.json \
    MBOX_MANAGER_AGENT_MOCK_ENABLED=false \
    MBOX_MANAGER_ADMIN_UI_ENABLED=false

LABEL manager.mbox.local/manager-runtime-contract="v1"
EXPOSE 8080
ENTRYPOINT ["/opt/mbox/venv/bin/mboxmgr"]
```

从 `build-mbox-mgr/` 构建，将 `AGENT_IMAGE` 换成实际基础镜像的固定版本或 digest：

```bash
docker build \
  --build-arg AGENT_IMAGE=registry.example.com/private/agent:1.2.3 \
  -t mbox-mgr:0.1.0 .
```

### 配置真实 Agent

`start-agent.sh` 使用 LF 换行，最后用 `exec` 启动 Agent 进程。若 Agent 是 Python
程序，使用基础镜像里 Agent 原有的 Python 绝对路径，以便加载其依赖。Manager 会注入
`MBOX_AGENT_ID`、`MBOX_RUNTIME_ID`、`MBOX_RUNTIME_PORT`、`MBOX_RUNTIME_DIR` 和
`MBOX_RUNTIME_BASE_PATH`。Agent 在分配的端口上监听，并通过 `GET /internal/status`
返回匹配的 Agent ID、Runtime ID 和工作目录。适配器负责将这些值映射到 Agent
自己的参数和环境变量。更多字段见 [Runtime 接口契约](api-boundaries.md)。

下面是指向适配器的最小 `runtime-specs.json`。调用创建 Runtime 接口时，
`runtime_spec` 使用 `agent-runtime-v1`。

```json
{
  "specs": {
    "agent-runtime-v1": {
      "command": ["/opt/agent/start.sh"]
    }
  }
}
```

启动 Manager 前，将包含至少一个有效 Spec 的配置只读挂载到 `/etc/mboxmgr/runtime-specs.json`。Agent 的服务地址和依赖配置在
部署时提供，凭据通过 Kubernetes Secret 文件挂载，再由 Runtime Spec 的 `secrets` 映射。
Worker Nginx 继续使用独立镜像。

### 验证组合镜像

从 MagicBox 的 `manager/` 目录检查组合镜像的标签、CLI 和 Agent 入口：

```bash
MBOX_MANAGER_IMAGE_AGENT_COMMAND=/opt/agent/start.sh \
  bash scripts/check-runtime-image.sh mbox-mgr:0.1.0
```

从存放实际 `runtime-specs.json` 的目录运行镜像。本机通过 `18080` 访问容器内的 `8080`：

```bash
docker run --rm --name mbox-worker \
  --publish 127.0.0.1:18080:8080 \
  --mount "type=bind,source=$(pwd)/runtime-specs.json,target=/etc/mboxmgr/runtime-specs.json,readonly" \
  mbox-mgr:0.1.0
```

另开终端，用 `docker exec mbox-worker mmctl health` 检查 Manager。再按
[真实 Runtime E2E](#真实-runtime-e2e) 创建实例，核对状态进入 `running`，并验证 Agent
业务接口能返回响应。若在本机运行，将 E2E 的 `--manager-url` 指向 `http://127.0.0.1:18080`。

## Kubernetes 参考清单

[deploy/kubernetes](../deploy/kubernetes/) 提供：

- Manager + 真实 Agent Process 的组合容器；
- 同 Pod Nginx 数据面容器；
- Manager 和 Agent UI 两个 ClusterIP Service；
- liveness、drain-sensitive readiness、`mmctl drain --wait` preStop；
- `maxSurge=1`、`maxUnavailable=0`、PDB 和最小 NetworkPolicy 骨架；
- Runtime Spec 和 Workspace 挂载。

使用前必须替换两个镜像占位符，并根据集群标签修改 NetworkPolicy 的调用方 selector：

- 8080 只允许 MagicBox Platform、Prometheus 和受控运维客户端；
- 8090 只允许 MagicBox Gateway 或受控内部数据面；
- 同 Pod Nginx 通过 loopback 访问 Manager，不需要开放 Manager Service 给业务用户。

参考资源值 `1 CPU / 8Gi` 和 300 秒 drain 是参考初始值。
真实聊天、插件和工具调用压测完成前，不得把它当作最终生产容量。

Worker 需要在部署的命名空间内找到 `mboxmgr-runtime-specs` 和 `mboxmgr-nginx-config`。
从 `manager/` 运行以下命令，替换命名空间和实际 Runtime Spec 路径：

```bash
worker_namespace=mbox-worker
runtime_specs=/path/to/runtime-specs.json
kubectl create namespace "$worker_namespace" --dry-run=client -o yaml | kubectl apply -f -
kubectl -n "$worker_namespace" create configmap mboxmgr-runtime-specs \
  --from-file=runtime-specs.json="$runtime_specs" --dry-run=client -o yaml \
  | kubectl -n "$worker_namespace" apply -f -
kubectl -n "$worker_namespace" create configmap mboxmgr-nginx-config \
  --from-file=nginx.conf.template=nginx/nginx.conf.template --dry-run=client -o yaml \
  | kubectl -n "$worker_namespace" apply -f -
kubectl -n "$worker_namespace" apply -k deploy/kubernetes
kubectl -n "$worker_namespace" rollout status deployment/mboxmgr-worker
```

模板默认使用 `emptyDir`。需要保留 Runtime 配置和用户数据时，把 `workspace` volume 改为
已有 PVC；跨 Pod 迁移需要存储真实支持 RWX，单节点 hostPath 即使声明 RWX 也不能证明
多节点可迁移。MagicBox Manager SQLite 只记录本 Pod 事实，上层不能把它当作期望状态数据库。

### 安全边界

在 API 鉴权和 Runtime 强隔离实现前，只允许同一可信域 Runtime 共存。管理
Service 不得改为 NodePort、LoadBalancer 或直接挂外部 Ingress；mmweb 和 Mock Agent 必须
保持关闭。NetworkPolicy 是临时补偿，不是 API 鉴权替代品；如果 8080 不能保持在可信
网络内，必须先实现鉴权。

示例未设置 `runAsNonRoot`，因为自定义基础镜像和其文件权限需要先做兼容核对。
上线前应在预生产验证非 root；若必须保留 root，应记录风险，并保持
`allowPrivilegeEscalation=false`、丢弃 capabilities 和 RuntimeDefault seccomp。

## 真实 Runtime E2E

### 执行

先对 Manager Service 做本地转发；需要验证业务路径时同时转发 Nginx Service：

```bash
kubectl -n <worker-namespace> port-forward svc/mboxmgr 8080:8080
kubectl -n <worker-namespace> port-forward svc/mboxmgr-agent-ui 8090:8090
```

在另一个终端执行基础用例：

```bash
python scripts/e2e-runtime.py \
  --manager-url http://127.0.0.1:8080 \
  --agent-id e2e-agent-001 \
  --runtime-spec agent-runtime-v1
```

- Agent 需要实例参数时，按挂载的 Runtime Spec 中声明的名称追加 `--param NAME=VALUE`，
  每个参数写一次。上面的最小 Spec 可以直接使用无参数命令。
- 需要验证业务路径时，追加 `--probe-url-template`。URL 需要指向可实际访问的只读接口，
  可用 `{agent_id}` 和 `{runtime_id}` 填充实例身份。要求网关上下文的 Agent 应通过已配置的
  网关访问。
- 默认每次生成唯一 Runtime ID。可用 `--runtime-id` 指定固定 ID，Manager 会原子地拒绝
  复用已有或正在创建的 Runtime。脚本只停止本次创建且 generation 仍匹配的实例，
  可用 `--keep-runtime` 保留现场。

脚本验证 `202 → running`、Manager 状态和容量。失败时最多读取 100 行 stderr。

### 联调结果

Manager 独立测试只在终端显示结果，不生成 CSV。需要保存和导出联调结果时使用 MagicBox Monitor。

单 Worker smoke 不能替代以下验收：

1. MagicBox Platform 对 409、422、429、503、interrupted、manager instance 变化和 generation
   的实际收敛。
2. MagicBox Gateway 只向 Ready Route 转发，迁移后稳定 URL 不变。
3. 带在线 Runtime 的 rollout、drain、preStop、迁移、坏镜像回滚和突发 Pod 退出。
4. 真实聊天、插件、工具调用负载下的 CPU、内存、PIDs、启动时延与错误率。

这些属于组合系统验收，需要真实集群、镜像、依赖和上游组件。MagicBox Manager 仓库提供
接口、参考清单和 smoke 工具，但不能在缺少外部环境时把它们标记为已通过。

## 发布与回滚记录

每次预生产演练至少保存：

- MagicBox Manager、Agent 后端、Agent UI 镜像 tag 与 digest；
- Runtime Spec 校验后的非敏感副本和 schema/数据库版本；
- Kubernetes Deployment、PDB、NetworkPolicy 与 Workspace 类型；
- E2E、业务请求、压测、rollout/drain 和回滚结果；
- Pod CPU/内存/重启、Manager metrics、Runtime 有界日志与残留进程/端口审计；
- 网络隔离、授权边界和 Runtime 隔离的验收结果。

回滚必须恢复上一组组合镜像和匹配的 Runtime Spec。Deployment Available 不是完整成功
条件；还要确认目标 Worker Ready、期望 Runtime Running、Gateway Route Ready 和业务
请求成功。
