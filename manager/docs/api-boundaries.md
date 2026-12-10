# Manager 接口与 Runtime 契约

Manager 负责 Worker 内的进程、状态和容量。Platform 持有期望状态、调度和
`route_id` 到 Runtime 的绑定，Gateway 提供外部业务入口。业务流量由 Worker Nginx
直接转发给 Agent。控制流量访问 Manager 的 8080 端口，可选管理页面位于 `/admin/`。

## 1. Runtime Spec

MagicBox Manager 通过 `MBOX_MANAGER_RUNTIME_SPECS` 加载受信 Runtime Spec 注册表。每个
Spec 描述一种 Agent Process 的命令、动态参数和自有环境变量。创建 Runtime 时必须显式
提供稳定 `runtime_id` 和已注册的 `runtime_spec`。API 不接受任意命令、启动参数或环境
变量名，只能提交该 Spec 预先声明的 Runtime 参数。
Manager 会为子进程注入独立的 Runtime 环境：

```text
MBOX_AGENT_ID=<agent_id>
MBOX_RUNTIME_ID=<runtime_id>
MBOX_RUNTIME_PORT=<动态或指定端口>
MBOX_RUNTIME_DIR=<workspace>/runtimes/<runtime_id>
MBOX_RUNTIME_BASE_PATH=/agents/<agent_id>/runtimes/<runtime_id>/
```

目标程序必须监听 `MBOX_RUNTIME_PORT` 并提供 `/internal/status`，返回匹配的 `agent_id`、
`runtime_id` 和 `runtime_dir`。pause、resume 是由 capabilities 声明的可选能力，业务接口
由 Runtime 自己定义。迁移期仍兼容旧 `/status` 路径。启动命令必须指向 Manager 所在
主机或容器内可访问的文件。

真实 Agent 使用自己的参数名或环境变量时，可在 Runtime Spec 中映射：

```json
{
  "specs": {
    "agent-python-v1": {
      "command": ["/opt/my-agent/bin/agent"],
      "arguments": [
        "serve",
        "--listen-port", "{runtime_port}",
        "--instance-id", "{runtime_id}",
        "--config-dir", "{runtime_dir}/config"
      ],
      "environment": {
        "MY_AGENT_ID": "{agent_id}",
        "MY_AGENT_DATA_DIR": "{runtime_dir}/data"
      },
      "parameters": {
        "app_id": {
          "environment": "APPID",
          "pattern": "[a-z0-9-]+"
        }
      },
      "secrets": {
        "DB_PASSWORD": {
          "file": "/var/run/secrets/agent/db-password"
        }
      }
    }
  }
}
```

映射值支持 `{agent_id}`、`{runtime_id}`、`{runtime_port}`、`{runtime_dir}`、
`{runtime_base_path}` 和 `{python_executable}`。其中 `{python_executable}` 是启动 Manager 的同一个 Python，适合
Python Agent，能避免 Windows 上裸 `python` 指向其他环境。Manager 始终额外注入五个
标准 `MBOX_*` 变量，Runtime Spec 不能覆盖它们。`command` 必须是非空字符串数组，
`arguments` 会追加在其后。注册表无效或文件不可读取时 MagicBox Manager 拒绝启动；引用
不存在的 Spec 返回 422。

`parameters` 将受校验的实例参数映射为固定环境变量；支持 `required`、`default`、
`pattern` 和 `max_length`，未声明参数或非法值返回 422。`secrets` 的键是目标环境变量，
`file` 指向 Kubernetes Secret 挂载文件；相对路径以 `runtime-specs.json` 所在目录为
基准。Secret 值只在启动时读取，不写入 SQLite、状态 API 或日志。子进程只继承必要的
操作系统环境、标准 `MBOX_*` 变量及 Spec 显式构造的环境，不继承 Manager 的其他 Secret。
创建请求只接受文档列出的字段，携带 `route_id` 等额外字段返回 422；route 绑定由 Platform
维护，不写入 Manager 状态、SQLite、指标、日志或子进程环境。

`venv` 可在 Runtime Home 内使用 `IfMissing` 创建虚拟环境，或通过 `Never` 要求环境
已经存在；启用后 `{python_executable}` 指向该 Runtime 的 Python。`health_check` 定义
HTTP 就绪路径和重试参数。默认 `identity_check` 继续校验 `/internal/status` 和旧
`/status`；只有受信 Spec 明确设置为 `null` 时才关闭身份响应校验。

`restart_policy` 支持 `Never`、`OnFailure` 和 `Always`，并由 `max_restarts`、
`restart_backoff_seconds` 限制本地快速恢复。Agent Process 使用独立进程组；stop、
generation 替换和 Manager shutdown 会终止整个进程树且不会触发自动重启。

部署时按实际环境填写 Runtime Spec 中的启动路径、服务地址和 Secret 挂载。

> **真实环境注意：** 镜像保留 `mock.server.agent_process`、`mock/server/agent_process.py`，用于本地开发、
> 集成测试和部署验证；生产环境必须保持 `MBOX_MANAGER_AGENT_MOCK_ENABLED=false`，不会
> 自动启动 Mock。生产镜像还必须放入真实 Agent 程序，并通过 Runtime Spec 配置真实程序的
> 容器内路径。真实 Agent 仍需遵守本节定义的 Runtime 环境和 HTTP 接口契约。

## 2. 三个接口平面

```text
管理客户端 / 上层控制面
        │
        ▼
MagicBox Manager 管理面 /internal/**
        │
        ├── 创建、停止进程
        ├── 状态、日志、容量
        └── 调用 Runtime 内部管理契约

MagicBox Manager
        │
        ▼
Runtime 内部管理面 /internal/**
        │
        ├── status（必须）
        ├── healthz（推荐）
        ├── pause（可选）
        └── resume（可选）

业务客户端 / Agent UI
        │
        ▼
Nginx → Runtime 业务面 /api/**
```

三个平面的路径前缀可能相同，但监听进程、调用方和安全边界不同：

| 平面 | 服务进程 | 典型调用方 | 是否通用 |
| --- | --- | --- | --- |
| MagicBox Manager 管理面 | MagicBox Manager | Controller、mmctl、mmweb、Nginx | 是 |
| Runtime 内部管理面 | Agent Process | MagicBox Manager | 最小契约通用，扩展可选 |
| Runtime 业务面 | Agent Process | Agent UI、业务客户端 | 否，由 Agent 自己定义 |

## 3. MagicBox Manager 管理接口

MagicBox Manager 管理接口统一使用 `/internal` 前缀，不承载通用业务数据面。

### 3.1. 系统状态

```text
GET /internal/healthz
GET /internal/readyz
GET /internal/metrics
GET /internal/capacity
GET /internal/status
POST /internal/drain
```

Kubernetes 使用 `healthz` 作为 liveness、`readyz` 作为 readiness。Manager 进入
`draining` 后 liveness 继续成功，readiness 返回 503。`drain` 拒绝新 Runtime；
`wait=true` 时等待活动 Runtime 由 Platform 迁移并停止，超时返回 409，不自行执行跨
Pod 迁移。`status` 是 Platform pull/reconcile 的事实状态，只包含 Manager 实例、容量
和 Runtime 状态，不包含启动命令、完整环境变量或 Secret。

### 3.2. Agent 与 Runtime 查询

```text
GET /internal/agents
GET /internal/agents/{agent_id}
GET /internal/runtimes
GET /internal/agents/{agent_id}/runtimes
GET /internal/agents/{agent_id}/runtimes/{runtime_id}
GET /internal/agents/{agent_id}/runtimes/{runtime_id}/logs
```

### 3.3. Runtime 生命周期

```text
POST /internal/agents/{agent_id}/runtimes
POST /internal/agents/{agent_id}/runtimes/{runtime_id}/start
POST /internal/agents/{agent_id}/runtimes/{runtime_id}/stop
POST /internal/agents/{agent_id}/runtimes/{runtime_id}/reset
DELETE /internal/agents/{agent_id}/runtimes/{runtime_id}
POST /internal/agents/{agent_id}/runtimes/{runtime_id}/pause
POST /internal/agents/{agent_id}/runtimes/{runtime_id}/resume
```

其中：

- 集合 POST 由受信控制面按指定 `runtime_id + runtime_spec + generation` 创建记录和进程；
  它不是对 Stopped 记录的唤醒接口。
- 单 Runtime 的 start 只唤醒 Stopped 记录，沿用原 `runtime_id`、generation、Runtime Home
  和已校验非 Secret 参数；Secret 在每次启动时从 Spec 声明的文件重新读取。
- stop 由 MagicBox Manager 终止 Agent Process，不要求 Runtime 提供 stop HTTP 接口。
- reset 只接受 Stopped Runtime，完整重建本地 Runtime Home 并递增 generation；它不清理
  Agent 外部业务状态，也不单独授权 Platform 跨 Route 复用。
- delete 先停止进程，再删除全部代次记录和 Runtime Home；不存在或重复删除均返回 204。
- delete 的 204 响应使用 `X-Mbox-Delete-Started-At`、`X-Mbox-Deleted-At`、
  `X-Mbox-Delete-Duration-Ms` 和 `X-Mbox-Delete-Result` 返回有界操作事实。Manager 只提供
  单 Runtime 删除；Platform 负责跨 Worker 批量编排。
- pause、resume 只有 Runtime 声明对应 capability 时才允许调用。

### 3.4. Nginx 路由解析

```text
GET /internal/agents/{agent_id}/runtimes/{runtime_id}/upstream
```

只有 running 且身份匹配的 Runtime 才返回动态端口：

```http
HTTP/1.1 204 No Content
X-Agent-Port: 53124
```

该接口只提供本次连接的路由事实，不持久化 Nginx upstream。


### 3.5. 平台幂等创建

生产控制面创建 Runtime 时必须传入平台生成的稳定 `runtime_id` 和已注册的
`runtime_spec`。相同 `agent_id + runtime_id` 且 Spec 摘要和规范化 Runtime 参数一致的
重复请求返回已有 Runtime；
身份或启动配置冲突返回固定 `409` 错误码。生产控制面、mmctl 和 mmweb 使用同一创建
契约，不提供省略 Runtime ID 的自动生成模式。

Runtime Spec 不能允许普通业务用户执行任意 Shell；命令、制品路径、参数和环境变量必须
预先注册在 `MBOX_MANAGER_RUNTIME_SPECS` 指向的受信配置中。

创建请求：

```json
{
  "runtime_id": "runtime-123",
  "runtime_spec": "agent-python-v1",
  "generation": 1,
  "parameters": {
    "app_id": "app-123"
  }
}
```

CLI 使用：

```text
mmctl runtime start agent-abc --runtime-id runtime-123 --runtime-spec agent-python-v1 \
  --generation 1 \
  --param app_id=app-123
```

Manager 持久化 `runtime_spec`、规范化内容计算得到的 `runtime_spec_hash`，以及包含
Runtime 参数但不包含 Secret 值的 `runtime_config_hash`。API 不接受 command、arguments
或任意 environment，只接受 Spec 声明并校验的非 Secret 参数；这些参数会持久化，以便
Stopped Runtime 按原 ID 恢复。参数不得承载凭据。

主动休眠恢复示例：

```text
POST /internal/agents/agent-abc/runtimes/runtime-123/stop
POST /internal/agents/agent-abc/runtimes/runtime-123/start
```

`starting`、`restarting`、`running` 状态的重复 start 返回当前幂等状态；`failed` 和
`interrupted` 不允许经该接口原地复活。Worker 丢失后的同 ID 重建仍由 Platform 使用集合
POST 和受信 Spec 完成。

`runtime-specs.json` 示例：

```json
{
  "specs": {
    "agent-python-v1": {
      "command": ["{python_executable}", "-m", "my_agent"],
      "arguments": [],
      "environment": {}
    },
    "agent-mock-v1": {
      "command": ["{python_executable}", "-m", "mock.server.agent_process"],
      "arguments": [],
      "environment": {}
    }
  }
}
```

Spec 必须先注册再使用；引用不存在返回 422，同一 Runtime 身份但 Spec 或摘要不一致返回
409。配置文件无效时 MagicBox Manager 拒绝启动。

测试工具可通过创建接口的 `create_only=true` 查询参数要求新建实例。Runtime ID 已存在或
正在创建时返回 409。停止接口的可选查询参数 `expected_generation` 用于校验当前实例代次，
不匹配时返回 409。

新建请求返回 202 和 `starting`；Platform 轮询状态直到 `running` 或 `failed`。相同
generation、Spec 摘要和参数摘要保持幂等；较低 generation 返回 409，较高 generation
由 Manager 停止旧进程树后受控替换。进程异常时，Manager 仅按受信 Spec 的有界重启策略
执行 Pod 内快速恢复。

## 4. Runtime 最小管理契约

### 4.1. 必须接口：status

目标路径：

```text
GET /internal/status
```

最小响应：

```json
{
  "agent_id": "agent-abc",
  "runtime_id": "runtime-123",
  "runtime_dir": "/var/lib/mboxmgr/runtimes/runtime-123",
  "state": "running",
  "capabilities": {}
}
```

MagicBox Manager 在启动阶段校验：

- `agent_id` 与创建请求一致。
- `runtime_id` 与创建请求中的平台稳定 ID 一致。
- `runtime_dir` 与 MagicBox Manager 创建的 Runtime Home 一致。
- HTTP 服务监听 `MBOX_RUNTIME_PORT`。

身份不匹配时，启动失败并终止本次创建的 Agent Process。

### 4.2. 推荐接口：healthz

```text
GET /internal/healthz
```

用于判断 Agent Process 是否仍能处理请求。第一版可以只返回：

```json
{"status":"ok"}
```

healthz 不替代 status 身份校验。

### 4.3. 可选接口：pause 和 resume

```text
POST /internal/pause
POST /internal/resume
```

只有 status 声明能力后，MagicBox Manager 才调用：

```json
{
  "capabilities": {
    "pause": true,
    "resume": true
  }
}
```

未声明 capability 等同于不支持。MagicBox Manager 收到对应管理请求时返回 409，不尝试调用
Runtime：

```json
{"detail":"Runtime does not support pause"}
```

## 5. Runtime Capability 模型

第一版使用布尔对象：

```json
{
  "capabilities": {
    "pause": true,
    "resume": true,
    "healthz": true
  }
}
```

规则：

1. 未知 capability 由 MagicBox Manager 忽略并保留向前兼容。
2. 未声明的 capability 默认为 false。
3. capability 在 Runtime 启动校验时保存，生命周期操作前再次以已保存值判断。
4. capability 描述管理能力，不描述 Agent 的具体业务 API。
5. 通用 stream 协议确定前，不增加 `stream: true` 作为所有 Agent 的要求。

MagicBox Manager 的 Runtime 状态响应应包含 capabilities，使 mmctl 和 mmweb 能根据能力展示
操作。mmctl 默认 Runtime 表格列出已启用能力；mmweb 和 Mock UI 不为不支持 pause/resume
的 Runtime 显示或启用对应按钮。

## 6. Runtime 业务接口

Runtime 业务接口由 Agent 自己定义，推荐统一放在：

```text
/api/**
```

示例 Runtime 可以提供：

```text
GET    /api/tasks
POST   /api/chat/completions
GET    /api/events
DELETE /api/sessions/{session_id}
```

MagicBox Manager 不解析请求体、不转换协议、不维护业务路由表，也不要求所有 Runtime 使用相同
业务路径。

## 7. Nginx 透明业务路由

### 7.1. 外部路径

统一外部前缀：

```text
/agents/{agent_id}/runtimes/{runtime_id}/api/{runtime_path}
```

例如：

```text
/agents/agent-a/runtimes/runtime-1/api/tasks
```

转发为：

```text
http://127.0.0.1:{runtime_port}/api/tasks
```

### 7.2. 转发流程

```text
客户端请求
→ Nginx 提取 agent_id、runtime_id 和剩余业务路径
→ Nginx 调用 MagicBox Manager /upstream
→ MagicBox Manager 校验 Runtime 状态并返回端口
→ Nginx 原样转发方法、Query、Body 和必要请求头
→ Runtime 处理业务
```

Nginx 不允许外部客户端访问 Runtime 的 `/internal/**`。
Nginx 也不代理 MagicBox Manager 的 `/internal/**`：8090 对该前缀统一返回 404。唯一例外是
Nginx 自己发起的 internal `auth_request` 子请求，它只能调用 Manager 的 Runtime
`upstream` 解析接口，客户端无法直接构造或访问该 location。

### 7.3. 协议兼容

| 协议 | 支持方式 |
| --- | --- |
| HTTP/JSON | 透明转发方法、Query 和 Body |
| SSE/Chunked | 关闭 Nginx 响应缓冲 |
| WebSocket | 配置 Upgrade/Connection 请求头 |
| 文件上传 | 配置请求体大小和临时目录 |
| gRPC | 需要独立路由和协议设计，不纳入普通 HTTP 代理 |

## 8. Base Path 与静态资源

Runtime UI 和业务接口不能假设部署在域名根路径。MagicBox Manager 应为每个子进程注入：

```text
MBOX_RUNTIME_BASE_PATH=/agents/{agent_id}/runtimes/{runtime_id}/
```

Runtime 应优先使用相对 URL：

```html
<script src="./app.js"></script>
```

避免：

```html
<script src="/app.js"></script>
```

绝对路径会丢失 Agent ID 和 Runtime ID。Runtime 返回重定向、Cookie Path 或生成业务 URL
时，也应使用 `MBOX_RUNTIME_BASE_PATH`。

## 9. 启动环境

MagicBox Manager 始终为每个 Runtime 注入：

```text
MBOX_AGENT_ID=<agent_id>
MBOX_RUNTIME_ID=<runtime_id>
MBOX_RUNTIME_PORT=<port>
MBOX_RUNTIME_DIR=<workspace>/runtimes/<runtime_id>
MBOX_RUNTIME_BASE_PATH=/agents/<agent_id>/runtimes/<runtime_id>/
```

以上五项均已实现。自定义进程也可以
通过 Runtime Spec 将这些标准上下文映射为自己的参数和环境变量。

## 10. 安全边界

1. 当前版本的 Manager API 依赖可信网络隔离。Token 和 Scope 见 [鉴权设计草案](auth.md)。
2. Runtime `/internal/**` 只允许 Pod 内 MagicBox Manager 访问，不经 Nginx 对外暴露。
3. Runtime `/api/**` 的用户身份和业务权限由上层网关或 Runtime 自己处理。
4. Nginx 通过内部子请求访问 Manager，解析 Runtime 端口和请求上下文。
5. MagicBox Manager 服务 Token 不得传递给 Runtime 业务客户端或浏览器。

## 11. 当前实现与迁移

### 11.1. 当前差异

当前 Mock Agent 已实现目标管理路径和业务路径：

```text
GET  /internal/status
GET  /internal/healthz
POST /internal/pause
POST /internal/resume
POST /api/stream
```

当前仍保留的兼容边界：

- Mock Agent 继续提供 `/status`、`/healthz`、`/pause`、`/resume`、`/stream` 旧路径。
- MagicBox Manager status 和控制调用优先使用新路径，404 时回退旧路径。
- MagicBox Manager 8080 和 Nginx 8090 均不暴露旧 `/internal/.../stream` 路径；业务 stream
  统一使用 8090 Runtime `/api/stream`。
- 通用 Agent stream 协议仍未定义。

## 12. 验收标准

完成目标设计后应满足：

- 只有 `/internal/status` 是 Runtime 强制管理接口。
- 不实现 pause/resume 的自定义 Runtime 能正常启动、运行和停止。
- mmweb 不显示 Runtime 未声明的可选操作。
- MagicBox Manager 不承载普通 Runtime 业务流量。
- Nginx 能透明代理不同 Runtime 的独立 `/api/**` 接口。
- 外部客户端无法通过 Nginx 访问 Runtime `/internal/**`。
- SSE 和 WebSocket 在对应 Nginx 配置下可工作。
- Base Path 下的 UI 静态资源、重定向和 Cookie 路径正确。
