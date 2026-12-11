# 系统架构

## 文档索引

1. [业务与管理链路](#1-业务与管理链路)
2. [组件职责](#2-组件职责)
3. [资源与状态](#3-资源与状态)
4. [访问边界](#4-访问边界)

## 1. 业务与管理链路

~~~mermaid
flowchart LR
    client[业务客户端] --> gateway[Gateway]
    gateway --> dispatcher[Platform Dispatcher]
    dispatcher --> nginx[Worker Nginx]
    nginx --> runtime[Agent Runtime]
    console[Monitor] --> controller[Platform Controller]
    controller --> manager[Worker Manager]
    manager --> runtime
    controller --> registry[(Redis Registry)]
    dispatcher --> registry
~~~

业务客户端通过 Gateway 访问 Agent。Dispatcher 从 Registry 获取可路由的 Runtime 信息，再把请求转发到该 Worker 的 Nginx。管理请求经独立的 Platform 入口提交，由 Controller 调谐状态并调用 Worker Manager。

## 2. 组件职责

| 组件 | 主要职责 |
| --- | --- |
| Gateway | 接收业务流量，配置路由与限流，保留 SSE 响应。 [路由契约](../gateway/docs/routing.md) |
| Platform Controller | 调谐 Kubernetes 资源、分配 Worker、维护 Registry 及 Runtime 生命周期。 |
| Platform Dispatcher | 解析 Agent 标识，选择共享 Runtime 或维护独占 Route 的请求路径。 [Platform 设计](../platform/docs/design.md) |
| Worker Manager | 读取 Runtime Spec，以子进程启动 Agent，维护进程状态、容量和本地运行目录。 [Runtime 契约](../manager/docs/api-boundaries.md) |
| Worker Nginx | 转发业务 API 和静态资源，通过 Runtime 路径定位目标进程。 |
| Monitor | 展示组件和 Worker 状态，通过内网管理入口执行受权限控制的操作。 [Monitor 配置](../monitor/README.md) |

## 3. 资源与状态

| 对象 | 用途 |
| --- | --- |
| Agent | 业务身份、是否接流量、期望运行状态、版本和 WorkerPool 引用 |
| AgentRevision | 某个版本的 Runtime Spec、业务端点及发布配置 |
| AgentRuntime | 一个 Runtime 的期望状态、Worker 绑定及实际运行状态 |
| WorkerPool | Worker 镜像、容量、扩缩容和 Pod 模板 |
| Route | 独占请求使用的稳定标识及其 Runtime 绑定，由 Platform Registry 维护 |

Agent、AgentRevision、AgentRuntime 和 WorkerPool 是集群级 Kubernetes 资源。Worker Pod 在配置指定的 Worker 命名空间内运行。排查时对照对象的 `spec`、`status` 和条件，以及 Worker Manager 上报的本地进程状态。 [资源作用域和身份](../platform/docs/design.md#4-资源作用域与身份)

## 4. 访问边界

Gateway 对公网提供业务入口。Platform 生命周期 API、Manager 管理端口和组件运维入口通过管理网络访问。业务 `Authorization` 与 `Cookie` 交给 Agent 处理；内部上下文头由可信组件写入。 [接口与鉴权](api.md)

Gateway 的配置存储可使用受管或外置 etcd。涉及 TLS、凭据与证书更新时，按所用部署方式执行。 [etcd 安全运维](../security/README.md)
