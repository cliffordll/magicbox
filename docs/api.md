# API 与 Runtime 接入

## 文档索引

1. [业务请求](#1-业务请求)
2. [Platform 管理接口](#2-platform-管理接口)
3. [Manager 与 Agent Runtime](#3-manager-与-agent-runtime)
4. [前端接入](#4-前端接入)

## 1. 业务请求

客户端从 Gateway 访问 `/agents/{agent_identifier}/…`。业务路径和请求格式由 Agent 定义。Mock Agent 提供 `POST /agents/ag-mock-acceptance/api/stream`，可用于验证 SSE 转发。 [Mock 请求示例](../deploy/dev/README.md#4-联调验收)

- 共享 Runtime 由 Dispatcher 在可用实例中选择。
- 独占 Runtime 首次请求可能返回 503，并带上 `X-Mbox-Route-ID`。按 `Retry-After` 重试时携带同一个 Route ID。
- 已释放的 Route 返回 410。业务方可以按业务策略创建新的 Route。
- 观察请求与 Runtime 的关联时，可记录响应中的 `X-Mbox-Route-ID` 和 `X-Mbox-Runtime-ID`。 [路由与流式转发](../gateway/docs/routing.md#2-route-与流式转发)

## 2. Platform 管理接口

在管理网络访问 Controller 的生命周期服务，使用 `Authorization: Bearer <token>`。Monitor 可调用该服务执行发布、切流、启停和下架。 [Monitor 连接配置](../monitor/README.md#2-配置组件连接)

| 操作 | 路径 |
| --- | --- |
| 按 ID 查询 Agent | `GET /v1/agents/{agent_id}` |
| 按 slug 查询 Agent | `GET /v1/agents/slugs/{agent_slug}` |
| 提交发布 | `POST /v1/agents/{agent_id}/publish` |
| 提交流量调整 | `PUT /v1/agents/{agent_id}/revisions/{revision_id}/traffic` |
| 下架预览和提交 | `POST /v1/agents/{agent_id}/offline/preview`、`POST /v1/agents/{agent_id}/offline` |
| 恢复和查询操作 | `POST /v1/agents/{agent_id}/restore`、`GET /v1/agents/{agent_id}/operations` |
| 管理独占 Route | `POST /internal/routes/{route_id}/dormant`、`POST /internal/routes/{route_id}/wake`、`DELETE /internal/routes/{route_id}` |
| 查询运行统计 | `GET /internal/statistics` |

发布和切流可能异步完成。查询 Agent 状态时可查看 `traffic_update` 的阶段、路由确认状态及错误。需要上线验收时，同时检查目标 Revision 的流量与 Runtime 就绪情况。 [Platform 版本模型](../platform/docs/design.md#5-agent-与-revision-版本模型)

## 3. Manager 与 Agent Runtime

Worker Manager 使用内网 `/internal/healthz`、`/internal/readyz`、`/internal/status`、`/internal/capacity` 和 `/internal/runtimes` 提供管理信息。可通过 `mmctl` 本地调试。 [Manager 调试与管理](../manager/README.md#调试-cli)

接入 Agent 时，在 Runtime Spec 声明可执行命令，并使用 Manager 注入的工作目录、Runtime ID 和端口。Agent 按契约提供状态接口和业务接口。 [Runtime Spec 与最小管理契约](../manager/docs/api-boundaries.md)

## 4. 前端接入

从 Runtime URL 前缀访问网页、静态资源和业务 API。前端构建产物与 Worker Nginx 打包，Agent 后端与 Manager 组成 Runtime 镜像。业务认证头和会话 Cookie 按 Gateway 和 Worker 的路由契约传递。 [静态资源与 Base Path](../manager/docs/api-boundaries.md#8-base-path-与静态资源) · [真实 Agent 网页镜像](../images/scripts/README.md#4-构建真实-agent-网页镜像)
