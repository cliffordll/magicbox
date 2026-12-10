# Mock Agent 前后端 Demo

> `mock/` 仅用于开发、联调和自动化测试，不是生产 Agent 实现。真实环境必须用真实
> Agent 替换 `mock.server.agent_process`，并配置对应的 `MBOX_MANAGER_RUNTIME_SPECS`。
> 真实 Agent 可以通过 Runtime Spec 将 Runtime 上下文转换为自己的参数或环境变量，但仍需
> 支持本文列出的 Process API；配置方法见 [Runtime Spec](../docs/api-boundaries.md#1-runtime-spec)。

mock/ 用于模拟 Worker Pod 中的两个 Pod 级能力：

- Agent Process：每个 Runtime 一个，由 MagicBox Manager 启停和管理。
- Agent UI：整个 Pod 共享一个，由 Nginx 提供静态页面。

UI 只通过 8090 访问 Runtime `/api/**` 数据面。Mock `/api/stream` 请求先由 Nginx 使用
内部子请求向 Manager 解析并校验动态端口，再由 Nginx 直接连接对应 Agent Process；
流式数据不经过 Manager。状态、日志和生命周期控制必须直接访问 8080 Manager，不能
通过 8090 转发。`agent-mock` 与普通 Agent 使用同一套规则。

## 文档索引

1. [目录](#1-目录)
2. [架构与端口](#2-架构与端口)
3. [独立启动 Agent Process](#3-独立启动-agent-process)
4. [共享 Nginx UI](#4-共享-nginx-ui)
5. [由 MagicBox Manager 管理 Agent](#5-由-magicbox-manager-管理-agent)
6. [Agent Process API](#6-agent-process-api)
7. [测试](#7-测试)

## 1. 目录

    mock/
    ├── web/
    │   └── index.html
    ├── server/
    │   ├── agent_process.py
    │   └── route_state.py
    ├── runtime-specs.json
    └── tests/

Nginx 模板位于 `nginx/`，运行方式见 [部署与联调](../docs/deployment.md)。

## 2. 架构与端口

    Worker Pod
    ├── mboxmgr                  Manager API
    ├── nginx                    一个共享 UI 端口
    ├── agent process A          独立内部端口
    ├── agent process B          独立内部端口
    └── agent process C          独立内部端口

外部浏览器通过 8090 访问共享 UI 和 Runtime `/api/**`；Nginx 仅使用内部子请求访问
Manager 的上游解析接口。控制客户端通过 8080 访问 Manager，8090 对外拒绝所有
`/internal/**` 请求。

## 3. 独立启动 Agent Process

从项目根目录执行：

    uv sync --dev
    $runtimeDir = (New-Item -ItemType Directory -Force .mboxmgr\runtimes\runtime-standalone).FullName
    $env:MBOX_AGENT_ID = "agent-mock"
    $env:MBOX_RUNTIME_ID = "runtime-standalone"
    $env:MBOX_RUNTIME_PORT = "8091"
    $env:MBOX_RUNTIME_DIR = $runtimeDir
    uv run python -m mock.server.agent_process

Mock Agent 不再解析 `--host`、`--port` 或 `--agent-id`，而是读取 Runtime 环境：

| 环境变量 | 用途 |
| --- | --- |
| MBOX_AGENT_ID | 所属逻辑 Agent |
| MBOX_RUNTIME_ID | 当前 Runtime 身份 |
| MBOX_RUNTIME_PORT | Agent HTTP 监听端口 |
| MBOX_RUNTIME_DIR | Runtime 独立目录绝对路径 |
| MBOX_MOCK_ROUTE_STATE_PATH | Mock Route 共享状态 SQLite；默认位于所有 Runtime 目录的共同父目录 |

Mock Agent 固定监听 loopback。由 Manager 启动时，上述变量会自动注入。
`MBOX_MOCK_ROUTE_STATE_PATH` 只用于本地恢复合同测试，不是生产状态存储；replacement
Runtime 必须指向同一个文件才能模拟外部状态恢复。

## 4. 共享 Nginx UI

共享 UI 页面位于 `mock/web/`。启动方式见 [本地 Nginx](../docs/deployment.md#本地-nginx)。
UI 从 `/agents/{agent_id}/runtimes/{runtime_id}/` 请求路径读取完整 Runtime 身份，并连接
已存在的实例，用于业务对话。例如访问
`http://127.0.0.1:8090/agents/agent-abc/runtimes/<runtime_id>/`。UI 不提供 ID
输入，也不查询、列出、创建、暂停或停止 Runtime；状态和生命周期管理由 8080 上的
`mmctl`、Manager 管理 UI 或上层控制系统负责。

## 5. 由 MagicBox Manager 管理 Agent

启动 Manager：

    uv run mboxmgr

Manager 默认加载 `mock/runtime-specs.json` 注册表，其中 `agent-mock-v1` 使用当前
Python 环境执行 `mock.server.agent_process`。生产环境应通过 `MBOX_MANAGER_RUNTIME_SPECS`
配置受信 Runtime Spec 注册表。每次创建必须显式引用其中一个 Spec。

开发测试时可让 Manager 自动启动内置 Mock Agent：

    $env:MBOX_MANAGER_AGENT_MOCK_ENABLED = "true"
    uv run mboxmgr

默认 Agent ID 为 `agent-mock`、Runtime ID 为 `runtime-agent-mock`、Runtime Spec 为
`agent-mock-v1`，默认端口为 8091，并会出现在 `mmctl agent list` 和 mmweb 中。这些值
分别通过 `MBOX_MANAGER_AGENT_MOCK_ID`、`MBOX_MANAGER_AGENT_MOCK_RUNTIME_ID`、
`MBOX_MANAGER_AGENT_MOCK_RUNTIME_SPEC` 和 `MBOX_MANAGER_AGENT_MOCK_PORT` 配置。
该能力默认关闭，真实环境不得启用。

PowerShell 示例：

    $env:MBOX_MANAGER_RUNTIME_SPECS = (Resolve-Path mock\runtime-specs.json).Path
    uv run mboxmgr

Linux 示例：

    export MBOX_MANAGER_RUNTIME_SPECS="$(pwd)/mock/runtime-specs.json"
    uv run mboxmgr

Manager 会为每个子进程注入 `MBOX_AGENT_ID`、`MBOX_RUNTIME_ID`、`MBOX_RUNTIME_PORT` 和
`MBOX_RUNTIME_DIR`。Runtime Spec 的 `command` 使用字符串数组，因此包含空格的路径无需
手工拼接 Shell 引号。完整配置格式见 [Runtime Spec](../docs/api-boundaries.md#1-runtime-spec)。

创建 Agent Runtime，Manager 会自动分配内部端口：

    uv run mmctl runtime start demo-agent --runtime-id runtime-demo-1 --runtime-spec agent-mock-v1
    uv run mmctl agent runtimes demo-agent
    uv run mmctl runtime status demo-agent <runtime_id>

status 输出的 components.agent.pid 和 components.agent.port 是 Agent Process 的实际
PID 和内部端口。Runtime 不再包含 ui 组件，因为 Nginx UI 是 Pod 级共享服务。

生命周期控制：

    uv run mmctl runtime pause demo-agent <runtime_id>
    uv run mmctl runtime resume demo-agent <runtime_id>
    uv run mmctl runtime stop demo-agent <runtime_id>

内部端口由 Manager 动态选择，不属于创建 API。重复提交相同 Agent ID、Runtime ID 和
Runtime Spec 会返回已有 Runtime；身份或 Spec 冲突返回 409。

## 6. Agent Process API

| 方法 | 路径 | 用途 |
| --- | --- | --- |
| GET | /healthz | 健康检查 |
| GET | /internal/status | Agent 身份、状态和 capabilities |
| GET | /internal/healthz | Runtime 健康状态 |
| POST | /internal/pause | 暂停对话（可选能力示例） |
| POST | /internal/resume | 恢复对话（可选能力示例） |
| POST | /internal/recover | 直连 Agent 时执行 Route 状态恢复握手 |
| POST | /api/_mbox/recover | 经 Worker Nginx 执行同一恢复握手，仅供受信 Platform 调用 |
| POST | /api/stream | Mock 业务流式对话 |

旧 `/status`、`/healthz`、`/pause`、`/resume`、`/stream` 在迁移期继续兼容。

Route 恢复模式使用以下内部 Header：

| Header | 用途 |
| --- | --- |
| X-Mbox-Route-ID | 保持不变的 Route 身份 |
| X-Mbox-Binding-Epoch | 每次 replacement 递增的绑定代次 |
| X-Mbox-Request-ID | Route 内业务请求幂等键 |

新 Route 在接受业务请求前先以 epoch 1 调用恢复握手。Runtime replacement 使用同一
Route ID 和递增后的 epoch 调用恢复握手；状态不存在、损坏或 epoch 跳跃时失败关闭，不创建
空会话。握手成功后，`/api/stream` 要求三个 Header 同时存在。关键状态和 request ID
结果在开始流式响应前提交，因此断流后使用相同 request ID 重试只返回已提交结果，不重复
追加消息。旧 epoch 的请求返回 `409 stale_binding_epoch`。

不携带上述三个 Header 时保留原无状态 Mock 行为，供现有本地 UI 和基础测试使用。生产
Agent 必须使用真正的外部状态服务、鉴权、保留策略和跨节点 fencing，不能复用这个 SQLite
测试桩。

## 7. 测试

    uv run pytest mock/tests
    uv run pytest
    uv run ruff check .
    uv run ruff format --check .
