# Gateway 路由契约

## 文档索引

1. [业务入口](#1-业务入口)
2. [Route 与流式转发](#2-route-与流式转发)
3. [限流与观测](#3-限流与观测)

## 1. 业务入口

[业务路由](../config/routes/agent-business.json) 接收 `/agents/{agent_identifier}/…`，也支持
由公共前缀提供上下文的业务路径。Dispatcher 把 Agent 标识解析成 Runtime，再交给 Worker Nginx。

Gateway 会设置公共协议、主机和端口，覆盖 Gateway 到 Dispatcher 的内部令牌头，并移除客户端
提供的内部身份、租户、用户、Runtime 和公共前缀头。业务 `Authorization` 和 `Cookie` 原样转发，
由 Agent 处理。APISIX 数据面拒绝 Platform 内部管理路径，管理入口由 Platform 独立部署。

## 2. Route 与流式转发

- 共享 Runtime 由 Dispatcher 在就绪实例之间选择，客户端无需提供 `X-Mbox-Route-ID`。
- 独占 Runtime 首次请求可能返回 503 和 `X-Mbox-Route-ID`。客户端按 `Retry-After` 重试，并带回同一个 ID。
- 已休眠或暂不可用的 Route 保留原 ID。收到 410 后按业务策略创建新 Route。
- APISIX 关闭上游自动重试和响应缓冲，保留 SSE 数据块、状态码以及
  `X-Mbox-Route-ID`、`X-Mbox-Runtime-ID` 等响应头。

## 3. 限流与观测

[流量策略](../config/traffic-policy.json) 控制来源 IP、Agent 路径和 Gateway 实例的限速、
配额和并发。来源 IP、Agent 和 Gateway 的计数保存在各 APISIX 实例本地。超过限额时返回 429。
独占 Route 的 ID 由 Platform 维护。

配置支持 Prometheus 与 OpenTelemetry。示例采样默认关闭，按环境配置采集端点。
排障用请求 ID 和指标定位请求，日志避免记录令牌、Cookie 和请求正文。
