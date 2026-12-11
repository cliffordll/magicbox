# MagicBox 综合管理台

`monitor/` 提供 Gateway、Platform 和 Manager 的统一网页入口，服务命令为 `mboxmonitor`。

## 文档索引

1. [本地启动](#1-本地启动)
2. [配置组件连接](#2-配置组件连接)
3. [访问权限与 Kubernetes](#3-访问权限与-kubernetes)
4. [验收](#4-验收)

## 1. 本地启动

在 `monitor/` 执行，Windows PowerShell 和 Linux Shell 使用相同的命令。

~~~sh
uv sync --locked --dev
uv run mboxmonitor
~~~

打开 [MagicBox 综合管理台](http://127.0.0.1:8070/)。默认监听本机，写操作关闭。独立启动时也能打开页面，集群或指标源尚未配置时各区会显示相应状态。

## 2. 配置组件连接

| 环境变量 | 用途 |
| --- | --- |
| `MBOX_MONITOR_KUBERNETES_CONTEXT` | 指定 kubectl context，默认使用当前 context |
| `MBOX_MONITOR_KUBERNETES_IN_CLUSTER` | Pod 内运行时设为 `true`，使用 ServiceAccount |
| `MBOX_MONITOR_WORKER_NAMESPACE` | Worker 命名空间，默认 `mbox-agent-runtime` |
| `MBOX_MONITOR_PLATFORM_NAMESPACE` | Platform 命名空间，默认 `mboxplatform-system` |
| `MBOX_MONITOR_GATEWAY_NAMESPACE` | Gateway 命名空间，默认 `mboxgateway-system` |
| `MBOX_MONITOR_DEFAULT_GATEWAY_URL` | 内部可访问的 MagicBox Gateway 数据面地址，也是压测允许访问的唯一入口 |
| `MBOX_MONITOR_RUNTIME_UI_BASE_URL` | 浏览器可访问的 Runtime UI 基地址，通常是网关外部地址 |
| `MBOX_MONITOR_PROMETHEUS_URL` | 可选的 Prometheus 查询地址，Gateway 页读取 APISIX 的请求速率、5xx 错误率和 P95 延迟 |
| `MBOX_MONITOR_GATEWAY_METRICS_JOB` | APISIX 指标的 `job` 标签，默认 `mboxgw`，须和实际抓取配置一致 |
| `MBOX_MONITOR_PLATFORM_LIFECYCLE_URL` | Platform 独立管理服务地址，集群内可用 `http://mboxplatform-lifecycle.mboxplatform-system.svc.cluster.local` |
| `MBOX_MONITOR_PLATFORM_LIFECYCLE_TOKEN` | Platform 管理令牌，由后端使用 |
| `MBOX_MONITOR_MANAGER_ADMIN_URLS` | 可选的 Worker Pod 名到浏览器可访问的 `mmweb` 地址的 JSON 映射，例如 `{"worker-a":"https://manager.example.com/admin/"}` |
| `MBOX_MONITOR_DATABASE_PATH` | 压测历史和操作记录的 SQLite 路径，容器部署可挂载持久卷 |

Gateway 页从 Kubernetes 读取部署状态。有 Prometheus 样本时显示按 APISIX Route 汇总的指标。Manager 页按 Worker 读取 `/internal/capacity`、`/internal/runtimes`，并展示独立的管理页入口。资源管理页保留 Agent、Route、Runtime 和 Worker 的关联追踪。

## 3. 访问权限与 Kubernetes

- 设置 `MBOX_MONITOR_VIEWER_PASSWORD` 时，浏览器可使用 `viewer` 登录查看。
- 设置 `MBOX_MONITOR_OPERATOR_PASSWORD` 后，可以通过页面里的「操作员登录」以 `operator` 登录。Agent、Route、Runtime 和 WorkerPool 等资源写操作还要求 `MBOX_MONITOR_CLUSTER_WRITE_ENABLED=true`。使用 Platform 生命周期操作时，还须配置独立管理服务和令牌。
- 内网 HTTPS 反向代理应保留原始 Host，并让 Uvicorn 识别可信代理传来的 HTTPS 协议。凭据通过环境变量或 Secret 注入。
- Kubernetes 读身份需要读取节点、Pod、Deployments、Runtime Specs ConfigMap 和 Platform CR，并使用 Worker 命名空间下的 Pod proxy 读取 Manager。WorkerPool 调整和定向重建使用另外授予的 Kubernetes 写权限。
- [Platform 部署与验收](../platform/docs/deployment.md)、[Gateway 部署与验收](../gateway/docs/deployment.md)、[Manager 启动与管理](../manager/README.md)。

使用容器时可在仓库根目录构建。

~~~sh
docker build -t mboxmonitor:dev monitor
~~~

构建参数 `KUBECTL_IMAGE` 可设为与集群版本匹配的 kubectl 镜像。

## 4. 验收

1. 在总览确认三个组件的状态，打开 Gateway 页核对部署副本和已有 Route 的指标。
2. 从 Platform 的 Agent 或 Route 找到 Runtime，再在 Manager 页核对它所在 Worker 的本地清单。
3. 用操作员在测试集群启停一个 Runtime，刷新状态后检查 Platform 和 Manager 的记录。确认查看账户无法执行相同操作。
4. 如需验证网关转发，在「压测任务」中使用已配置的 Gateway 和专用测试 Agent。压测操作需要操作员登录。
5. 在 `monitor/` 执行 `uv run pytest` 运行自动化测试。
