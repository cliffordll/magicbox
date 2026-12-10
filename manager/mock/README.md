# Mock Agent Demo

用于在本地验证 Agent Runtime 的启动、网页访问、流式请求和路由恢复。

## 文档索引

1. [目录](#1-目录)
2. [联调网页与 Runtime](#2-联调网页与-runtime)
3. [独立调试 Server](#3-独立调试-server)
4. [Mock 接口与状态恢复](#4-mock-接口与状态恢复)
5. [测试](#5-测试)

## 1. 目录

| 路径 | 用途 |
| --- | --- |
| [web/index.html](web/index.html) | 网页 Demo，由 Worker Nginx 提供 |
| [server/agent_process.py](server/agent_process.py) | Agent Runtime Demo，提供健康检查、生命周期接口和流式响应 |
| [server/route_state.py](server/route_state.py) | 保存路由恢复用例的状态 |
| [runtime-specs.json](runtime-specs.json) | 声明 Manager 如何启动 `agent-mock-v1` |
| [tests/](tests/) | Mock 接口、路由恢复和网页联调测试 |

## 2. 联调网页与 Runtime

1. 按 [Manager 快速开始](../README.md#快速开始) 启用内置 Mock，并启动 Manager 和 Nginx。
2. 在 `manager/` 执行 `uv run mmctl agent runtimes agent-mock`。默认运行的实例是
   `runtime-agent-mock`，状态应为 `running`。
3. 打开 [Mock Agent 网页](http://127.0.0.1:8090/agents/agent-mock/runtimes/runtime-agent-mock/)，
   发一条消息，确认页面收到流式回复。

需要单独测试 Runtime 的创建和停止时，在 `manager/` 执行以下命令。Manager 会给该实例分配端口。

```bash
uv run mmctl runtime start demo-agent --runtime-id runtime-demo-1 --runtime-spec agent-mock-v1
uv run mmctl runtime status demo-agent runtime-demo-1
uv run mmctl runtime stop demo-agent runtime-demo-1
```

## 3. 独立调试 Server

跳过 Manager 和 Nginx 时，可以直接启动 Mock Server。以下 PowerShell 命令从
`manager/` 执行，示例使用 `8092`，避开内置 Mock 默认使用的 `8091`。

```powershell
$env:MBOX_AGENT_ID = "agent-mock"
$env:MBOX_RUNTIME_ID = "runtime-standalone"
$env:MBOX_RUNTIME_PORT = "8092"
$env:MBOX_RUNTIME_DIR = (New-Item -ItemType Directory -Force .mboxmgr\runtimes\runtime-standalone).FullName
uv run python -m mock.server.agent_process
```

另开终端访问 [Server 状态接口](http://127.0.0.1:8092/internal/status)，确认返回的 Agent ID
和 Runtime ID 与命令中的配置一致。由 Manager 启动时，这些环境变量会自动注入。

## 4. Mock 接口与状态恢复

| 方法 | 路径 | 用途 |
| --- | --- | --- |
| GET | /healthz | 健康检查 |
| GET | /internal/status | Agent 身份、状态和 capabilities |
| GET | /internal/healthz | Runtime 健康状态 |
| POST | /internal/pause | 暂停对话（可选能力示例） |
| POST | /internal/resume | 恢复对话（可选能力示例） |
| POST | /internal/recover | 直连 Agent 时执行 Route 状态恢复握手 |
| POST | /api/_mbox/recover | 经 Worker Nginx 执行同一恢复握手，用于联调 Platform 恢复逻辑 |
| POST | /api/stream | Mock 业务流式对话 |

### 路由状态恢复

路由恢复用例通过以下请求头模拟 Platform 的绑定和重试行为：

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

普通网页对话使用无状态模式。恢复用例通过 `MBOX_MOCK_ROUTE_STATE_PATH` 指定共享的 SQLite 文件，替换前后的两个 Runtime 使用同一路径。

## 5. 测试

在 `manager/` 执行：

```bash
uv run pytest mock/tests
```
