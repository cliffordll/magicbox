# MagicBox Manager API 鉴权设计

## 1. 文档状态

本文是 MagicBox Manager API 鉴权设计草案。当前版本尚未实现接口级鉴权。

目标是保护 MagicBox Manager 管理面，同时保持 Kubernetes 健康探针、Prometheus 指标采集、
Nginx 动态路由解析和 mmctl 运维访问各自使用最小权限。

## 2. 设计原则

1. 按接口能力授权，不按尚未确定的组件角色授权。
2. Kubernetes Secret 以只读文件方式提供凭据，不在命令行或普通环境变量中传递明文
   Token。
3. 浏览器不能获得 MagicBox Manager 服务 Token。
4. 健康检查、指标、查询、路由解析、控制和调试使用独立权限。
5. Token、消息正文和日志内容不得写入鉴权错误、应用日志或 Prometheus 标签。
6. 第一版使用固定 Bearer Token；OIDC、mTLS 和用户级 RBAC 留给上层平台。

## 3. 接口与 Scope

### 3.1. Probe：免鉴权

```text
GET /internal/healthz
GET /internal/readyz
```

这些接口只返回存活或就绪状态，默认允许 Kubernetes probe 无凭据访问。

### 3.2. Metrics：`metrics:read`

```text
GET /internal/metrics
```

典型调用方是 Prometheus。监控凭据只能读取指标，不能查询或控制 Runtime。

### 3.3. Runtime 查询：`runtime:read`

```text
GET /internal/capacity
GET /internal/status
GET /internal/agents
GET /internal/agents/{agent_id}
GET /internal/runtimes
GET /internal/agents/{agent_id}/runtimes
GET /internal/agents/{agent_id}/runtimes/{runtime_id}
GET /internal/agents/{agent_id}/runtimes/{runtime_id}/logs
```

第一版将状态、容量和日志查询合并为一个 scope。若生产日志包含更高敏感度信息，后续可
将日志拆分为 `runtime:logs`。

### 3.4. 路由解析：`runtime:route`

```text
GET /internal/agents/{agent_id}/runtimes/{runtime_id}/upstream
```

Nginx 使用该接口获取已校验的动态 Agent Process 端口。Nginx 只需要该 scope，不应拥有
创建、停止、暂停或恢复 Runtime 的权限。

### 3.5. 生命周期控制：`runtime:control`

```text
POST /internal/agents/{agent_id}/runtimes
POST /internal/drain
POST /internal/agents/{agent_id}/runtimes/{runtime_id}/stop
POST /internal/agents/{agent_id}/runtimes/{runtime_id}/pause
POST /internal/agents/{agent_id}/runtimes/{runtime_id}/resume
```

第一版将创建和生命周期操作合并为一个 scope；控制面协议确定后，可以进一步拆分
`runtime:create`、`runtime:update` 和 `runtime:delete`。

### 3.6. Runtime 业务请求

Runtime `/api/**` 业务请求不属于 MagicBox Manager scope，也不通过 8080。业务鉴权由
8090 数据面和 Runtime 自身负责；Manager Token 不得传给业务客户端。

## 4. 权限矩阵

| Scope | 典型用途 | 允许能力 |
| --- | --- | --- |
| 无 | Kubernetes Probe | 仅 `/internal/healthz`、`/internal/readyz` |
| `metrics:read` | Prometheus | 读取 Prometheus 指标 |
| `runtime:read` | mmctl、管理平台 | 状态、容量和日志查询 |
| `runtime:route` | Nginx | 解析动态 Agent Process 端口 |
| `runtime:control` | 管理员、上层控制面 | 创建和生命周期控制 |

一个凭据可以包含多个 scope，但调用方应遵循最小权限原则。第一版不定义 scope 继承，
例如 `runtime:control` 不自动包含 `runtime:read`，需要显式配置。

## 5. 配置格式

### 5.1. MagicBox Manager 配置

建议新增：

| 环境变量 | 默认值 | 用途 |
| --- | --- | --- |
| `MBOX_MANAGER_AUTH_ENABLED` | `false` | 启用 API 鉴权 |
| `MBOX_MANAGER_AUTH_CONFIG_FILE` | 空 | 鉴权配置文件路径 |

启用鉴权但配置文件缺失、不可读、格式错误、没有有效凭据或 Token 文件为空时，MagicBox
Manager 必须拒绝启动。

### 5.2. 鉴权配置文件

```json
{
  "credentials": [
    {
      "name": "prometheus",
      "token_file": "/var/run/secrets/mbox-manager/prometheus-token",
      "scopes": ["metrics:read"]
    },
    {
      "name": "nginx",
      "token_file": "/var/run/secrets/mbox-manager/nginx-token",
      "scopes": ["runtime:route"]
    },
    {
      "name": "operator",
      "token_file": "/var/run/secrets/mbox-manager/operator-token",
      "scopes": ["runtime:read", "runtime:control"]
    }
  ]
}
```

配置文件只引用 Token 文件，不直接保存 Token。`name` 只用于配置诊断，不能作为
Prometheus 标签，也不能在鉴权失败响应中暴露。

## 6. 请求与响应

客户端使用标准 Bearer Token：

```http
Authorization: Bearer <token>
```

| 场景 | HTTP 状态码 | 说明 |
| --- | --- | --- |
| 未提供凭据 | 401 | 返回通用未认证信息 |
| Token 错误 | 401 | 不说明正确凭据或配置名称 |
| Token 正确但 scope 不足 | 403 | 返回缺少访问权限，不返回 Token |
| healthz | 200/探针错误 | 默认不要求 Token |
| 鉴权配置无效 | 拒绝启动 | 不进入部分保护状态 |

Token 比较必须使用固定时间比较。Bearer 头解析应拒绝空 Token、重复 Authorization 头和
不支持的认证 scheme。

## 7. 调用方接入

### 7.1. mmctl

建议新增全局参数和环境变量：

```text
mmctl --token-file /path/to/token capacity
MBOX_MANAGER_AUTH_TOKEN_FILE=/path/to/token
```

优先级：

```text
--token-file
→ MBOX_MANAGER_AUTH_TOKEN_FILE
→ 无凭据
```

不提供 `--token <明文>`，避免 Token 出现在 Shell 历史和进程参数中。

### 7.2. Nginx

Nginx 对 `/upstream` 的内部请求注入只具备 `runtime:route` 的凭据。浏览器到 Nginx 的
用户凭据由 Nginx 透明传递到 Agent Process，并由 Agent Process 负责业务鉴权；Nginx 持有的 MagicBox Manager Token 不能代表浏览器
用户身份。

### 7.3. Prometheus

Prometheus 使用只具备 `metrics:read` 的 Secret，并通过 PodMonitor、ServiceMonitor 或
scrape 配置的 bearer token file 访问 `/internal/metrics`。

### 7.4. mmweb

mmweb 不在 JavaScript、HTML、URL、本地存储或 Cookie 中保存 MagicBox Manager 服务 Token。
生产环境应采用：

```text
浏览器
→ 上层认证代理
→ 代理验证用户并注入受限内部凭据
→ MagicBox Manager
```

在上层认证代理未确定前，`MBOX_MANAGER_ADMIN_UI_ENABLED` 应在生产环境保持关闭。

## 8. 指标与日志

建议新增：

```text
mboxmgr_auth_failures_total{reason="missing"}
mboxmgr_auth_failures_total{reason="invalid"}
mboxmgr_auth_failures_total{reason="forbidden"}
```

`reason` 只使用固定枚举。不得将 Token、凭据名称、Agent ID、Runtime ID 或请求正文作为
指标标签。应用日志可以记录请求路径、状态码和固定失败原因，但不能记录 Authorization
请求头。

## 9. Kubernetes Secret 示例

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: mbox-manager-auth
type: Opaque
stringData:
  prometheus-token: replace-me
  nginx-token: replace-me
  operator-token: replace-me
```

部署配置应分别挂载所需文件，并使用只读 volume。示例中的值只用于说明，不能提交真实
凭据。

## 10. 实施顺序

1. 定义配置模型、固定 scope 和路径映射。
2. 加载并校验鉴权配置及 Token 文件。
3. 实现 Bearer Token 认证和固定时间比较。
4. 保护 Runtime、capacity、metrics 和 admin 路径，保留 healthz 探针策略。
5. mmctl 支持 Token 文件。
6. Nginx 与 Prometheus 增加凭据注入示例。
7. 增加鉴权指标、测试和安全日志检查。

## 11. 暂不实现

- OIDC/OAuth2 和用户登录。
- JWT 签发、刷新和撤销。
- mTLS 证书管理。
- 用户级或租户级 RBAC。
- 按 Agent ID 或 Runtime ID 授权。
- Controller、Dispatcher 固定角色绑定。
- 浏览器直接持有 MagicBox Manager Token。

上述能力应由上层安全和控制面设计确定后再扩展。
