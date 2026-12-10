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

项目 Dockerfile 提供带 Mock Agent 的开发镜像。构建生产镜像时，通过派生镜像安装
真实 Agent，并挂载包含容器内启动路径、参数和环境变量的 Runtime Spec。生产环境
应关闭 Mock 模式。镜像声明 `manager.mbox.local/manager-runtime-contract=v1` 后，可运行：

```bash
MBOX_MANAGER_IMAGE_AGENT_COMMAND=/opt/agent/start.sh bash scripts/check-runtime-image.sh registry.example.com/mbox/mboxmgr-runtime:1.0.0
```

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

```bash
kubectl -n <worker-namespace> apply -k deploy/kubernetes
kubectl -n <worker-namespace> rollout status deployment/mboxmgr-worker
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

在另一个终端执行。`--probe-url-template` 必须替换为真实 Agent 的只读业务接口：

```bash
python scripts/e2e-runtime.py \
  --manager-url http://127.0.0.1:8080 \
  --agent-id e2e-agent-001 \
  --runtime-id runtime-e2e-agent-001 \
  --runtime-spec agent-runtime-v1 \
  --param app_id=e2e-app-001 \
  --param app_name=e2e-app \
  --param tenant_id=e2e-tenant \
  --param account=e2e-account \
  --probe-url-template 'http://127.0.0.1:8090/agents/{agent_id}/runtimes/{runtime_id}/api/<read-only-endpoint>'
```

脚本会拒绝复用已有 Runtime，验证 `202 -> running`、Manager status/capacity 和可选业务
请求；失败时只读取最多 100 行日志，最后停止本次创建的 Runtime。需要保留现场时显式加
`--keep-runtime`，并由操作者之后按准确 ID 清理。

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
