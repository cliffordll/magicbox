# MagicBox Manager

`mboxmgr` 在 Worker 内启动、监控和回收 Agent Runtime。`mmctl` 通过 HTTP 调试 Manager。
Worker Nginx 解析 Runtime 端口，直接将静态页面和业务请求交给对应 Runtime。

## 文档索引

1. [快速开始](#快速开始)
2. [调试 CLI](#调试-cli)
3. [运维与开发文档](#运维与开发文档)
4. [环境变量参考](#环境变量参考)
5. [测试](#测试)

## 快速开始

从 MagicBox 仓库根目录执行 `cd manager`，再运行下面的命令。需要 Python 3.12 和 uv，运行 Agent UI 还需将 Nginx 加入 PATH。

**PowerShell**

```powershell
uv sync --dev
$env:MBOX_MANAGER_HOST = "127.0.0.1"
$env:MBOX_MANAGER_PORT = "8080"
$env:MBOX_MANAGER_AGENT_MOCK_ENABLED = "true"
$env:MBOX_MANAGER_ADMIN_UI_ENABLED = "true"
uv run mboxmgr
```

**Linux**

```bash
uv sync --dev
export MBOX_MANAGER_HOST=127.0.0.1
export MBOX_MANAGER_PORT=8080
export MBOX_MANAGER_AGENT_MOCK_ENABLED=true
export MBOX_MANAGER_ADMIN_UI_ENABLED=true
uv run mboxmgr
```

`uv sync --dev` 会创建或更新项目的 `.venv/`，并安装运行和开发依赖。
上面的环境变量让 Manager 监听本机 `8080`，并启用 Mock Agent 和网页管理界面。
`uv run mboxmgr` 会在前台启动 Manager，联调期间请保持这个终端运行。

在另一个终端进入 `manager/` 后查询状态，或打开 [Manager 管理页面](http://127.0.0.1:8080/admin/)。

```bash
# 检查 Manager 是否响应，正常时返回 status: ok
uv run mmctl health

# 查看活动 Runtime 数量、剩余容量和并发启动上限
uv run mmctl capacity

# 列出 Mock Agent 的 Runtime，确认 runtime-agent-mock 处于 running 状态
uv run mmctl agent runtimes agent-mock
```

在 Manager 目录启动 Nginx，再打开 [Mock Agent 前端 Demo](http://127.0.0.1:8090/agents/agent-mock/runtimes/runtime-agent-mock/)。

```bash
# 生成本地 Nginx 配置并检查语法
uv run python scripts/start-nginx-local.py --test

# 在前台启动 Nginx，监听本机 8090。按 Ctrl+C 结束前台运行
uv run python scripts/start-nginx-local.py --foreground
```

## 调试 CLI

`mmctl` 默认连接 `http://127.0.0.1:8080`，也可以通过 `--url` 显式指定 Manager 地址。

```bash
# 查看 CLI 总览和 Runtime 子命令的参数
uv run mmctl --help
uv run mmctl runtime --help

# 列出当前 Manager 管理的 Runtime
uv run mmctl runtime list

# 显式指定 Manager 地址，并将请求超时设为 10 秒
uv run mmctl --url http://127.0.0.1:8080 --timeout 10 health

# 在 Kubernetes Worker 的 Manager 容器里检查健康状态
kubectl exec <worker-pod> -c manager-runtime -- mmctl health
```

## 运维与开发文档

- [Runtime Spec、生命周期和 HTTP 接口](docs/api-boundaries.md)
- [本地 Nginx、组合镜像、Kubernetes 与联调](docs/deployment.md)
- [Mock Agent API 与恢复示例](mock/README.md)
- [Manager 鉴权设计草案](docs/auth.md)

## 环境变量参考

MagicBox Manager 配置使用 `MBOX_MANAGER_` 前缀，并支持从进程环境或项目根目录 `.env` 文件
读取。mmctl、手动 Mock Agent 和 Nginx 启动脚本读取各自进程环境；修改变量后需要重启
对应进程。

| 环境变量 | 默认值 | 组件 | 用途 | 说明 |
| --- | --- | --- | --- | --- |
| `MBOX_MANAGER_HOST` | `0.0.0.0` | MagicBox Manager | Manager HTTP 监听地址 | 按网络隔离要求设置 |
| `MBOX_MANAGER_PORT` | `8080` | MagicBox Manager | Manager HTTP 监听端口 | 与探针、CLI 和 Nginx 上游保持一致 |
| `MBOX_MANAGER_LOG_LEVEL` | `info` | MagicBox Manager | Manager 的 Uvicorn 日志级别 | 推荐 `info` 或 `warning` |
| `MBOX_MANAGER_RUNTIME_SPECS` | `mock/runtime-specs.json` | MagicBox Manager | 受信 Runtime Spec 注册表路径 | 生产环境必须替换为真实配置；支持六个标准占位符 |
| `MBOX_MANAGER_MAX_ACTIVE_RUNTIMES` | `32` | MagicBox Manager | Pod 内活动 Runtime 总上限 | starting、running、paused、stopping 计入 |
| `MBOX_MANAGER_MAX_ACTIVE_RUNTIMES_PER_AGENT` | `8` | MagicBox Manager | 单 Agent ID 活动 Runtime 上限 | 线上 WorkerPool 显式配置为 32 |
| `MBOX_MANAGER_MAX_CONCURRENT_STARTS` | `4` | MagicBox Manager | 每个 Worker Pod 的 Agent Process 并发启动上限 | 1 核 CPU 建议设为 1；等待启动许可不占用单次启动超时 |
| `MBOX_MANAGER_MAX_CONCURRENT_DELETES` | `4` | MagicBox Manager | Runtime Home 并发删除上限 | 限制显式批量删除对状态接口的影响 |
| `MBOX_MANAGER_AGENT_START_TIMEOUT_SECONDS` | `10` | MagicBox Manager | 启动、监听和身份校验总超时 | 超时会终止未登记的 Agent Process |
| `MBOX_MANAGER_AGENT_CONTROL_TIMEOUT_SECONDS` | `3` | MagicBox Manager | pause、resume 控制请求超时 | 超时保持原 Runtime 状态 |
| `MBOX_MANAGER_DRAIN_TIMEOUT_SECONDS` | `30` | MagicBox Manager | drain wait 模式等待活动 Runtime 清零的最长秒数 | 超时返回 409，不负责跨 Pod 迁移 |
| `MBOX_MANAGER_ENABLE_FAULT_INJECTION` | `false` | MagicBox Manager | 开启测试专用 Agent Process 崩溃接口 | 仅在隔离验收环境开启；生产环境保持关闭 |
| `MBOX_MANAGER_ADMIN_UI_ENABLED` | `false` | MagicBox Manager | 启用 `/admin/` 内嵌管理 UI | 无鉴权时仅在可信内部网络启用 |
| `MBOX_MANAGER_AGENT_MOCK_ENABLED` | `false` | MagicBox Manager | Manager 启动内置 Mock Agent | 生产环境必须保持关闭 |
| `MBOX_MANAGER_AGENT_MOCK_ID` | `agent-mock` | MagicBox Manager | 内置 Mock Agent 的默认 ID | 仅用于开发测试 |
| `MBOX_MANAGER_AGENT_MOCK_RUNTIME_ID` | `runtime-agent-mock` | MagicBox Manager | 内置 Mock Runtime 的稳定 ID | 仅用于开发测试 |
| `MBOX_MANAGER_AGENT_MOCK_RUNTIME_SPEC` | `agent-mock-v1` | MagicBox Manager | 内置 Mock 使用的 Runtime Spec | 必须存在于注册表中 |
| `MBOX_MANAGER_AGENT_MOCK_PORT` | `8091` | MagicBox Manager | 内置 Mock Agent 的默认端口 | 仅用于开发测试 |
| `MBOX_MANAGER_WORKSPACE` | `.mboxmgr` | MagicBox Manager / Nginx | 数据、日志、锁和生成配置的根目录 | 容器中应使用持久卷绝对路径 |
| `MBOX_MANAGER_RUNTIME_LOG_MAX_BYTES` | `1048576` | MagicBox Manager | 每个 Runtime 当前日志文件的轮转阈值 | 不得小于 1024 |
| `MBOX_MANAGER_RUNTIME_LOG_RETENTION` | `20` | MagicBox Manager | 保留的旧 Runtime 日志代数 | 当前已登记 Runtime 不受清理影响 |
| `MBOX_MANAGER_AGENT_UI_SESSION_TTL_SECONDS` | `28800` | MagicBox Manager | Agent UI Cookie登录态有效期 | 60至604800秒；Cookie按Slug隔离 |
| `MBOX_MANAGER_URL` | `http://127.0.0.1:8080` | mmctl | CLI 默认连接的 Manager 地址 | 可配置远程、HTTPS 或 Service 地址 |
| `MBOX_MANAGER_NGINX_PORT` | `8090` | Nginx | Agent UI 监听端口 | 发布端口需与其一致 |
| `MBOX_MANAGER_UPSTREAM` | `http://127.0.0.1:8080` | Nginx | Nginx 访问 Manager 的内部地址 | 独立容器中使用 Manager 服务地址 |
| `MBOX_MANAGER_IDAM_UPSTREAM` | `http://127.0.0.1:32101` | Nginx | `/api/idam/*`目标地址 | 本地脚本默认使用 `http://127.0.0.1:32101` |

布尔变量使用 `true` 或 `false`。`MBOX_AGENT_ID` 和 `MBOX_RUNTIME_*` 由 Manager 为每个子进程
单独注入，不是用户配置的 Manager 全局环境变量。

`--url` 会覆盖 `MBOX_MANAGER_URL`。客户端不能使用监听地址 `0.0.0.0`；修改
`MBOX_MANAGER_PORT` 后，应同步修改本地 `MBOX_MANAGER_URL` 和
`MBOX_MANAGER_UPSTREAM`。`mmctl --timeout` 默认 5 秒，目前没有对应环境变量。

MagicBox Manager 在创建 Runtime Home 和 Agent Process 前同时检查 Pod 活动 Runtime 总量与
单 Agent 活动 Runtime 数量；达到上限返回 429。并发启动通过信号量限制；Runtime 拿到并发
槽位后，进程启动、端口监听和身份校验共享启动超时，超时会清理未登记进程并释放配额。pause、resume
控制请求超过配置时间返回 504，Runtime 保持原状态。stopped、failed、interrupted 不计入
活动配额。对已经 stopped 的 Runtime 重复调用 stop 返回当前 stopped 状态，便于控制面安全重试；
不存在的 Runtime 或不匹配的 Agent 身份仍返回 404。

Linux 上停止会清理 Runtime 的整个进程组，即使主进程已经退出；剩余子进程在 3 秒宽限期后
会被强制结束。进程退出等待和日志收尾也有超时边界；收尾超时返回 504 并保留 stopping 状态，
控制面可重试，不会提前释放配额或删除 Runtime Home。异常退出的监督流程也会清理残留进程组，
避免继承日志句柄的子进程让停止或重启一直等待。
强杀后还会确认进程组中没有非僵尸成员；无法确认时停止收尾失败。后续状态和容量查询不会把
清理未完成的 stopping 改成 failed；只有确认收尾成功后才释放活动配额。
自动重启创建新进程时先登记其句柄和 PID，再进行就绪检查；检查或清理失败后的停止重试
始终针对新进程，避免错误清理旧进程后释放配额。
首次启动及恢复、代际替换共用相同的进程登记流程。启动失败但清理未完成时保留 stopping
记录、进程引用和配额（包含同步启动），仍可通过 stop 重试。清理确认完成的进程记录完成标记，
后续操作不再向其旧 PID 发信号。Manager 退出会逐个尝试清理全部 Runtime，最后汇总失败；
进程清理失败项保留引用和状态供重试，不因前一个 Runtime 超时而跳过后续项。
退出时状态写入失败也会继续清理后续 Runtime，并保证监督任务收尾；进程已清理的失败项仅补写
状态，不重新向旧 PID 发信号。

这些限制只保护 MagicBox Manager 管理的本地进程。Nginx 直连 Runtime `/api/**` 的并发应由 Nginx
或上层流量组件限制；CPU 和内存硬限制由 Kubernetes Pod/容器资源配置负责。

每个 Runtime 分别生成 stdout 和 stderr 文件，并各保留一个 `.1` 轮转文件，因此单个
Runtime 最多约占 `4 × MBOX_MANAGER_RUNTIME_LOG_MAX_BYTES`。重启后不再被当前 Runtime
引用的旧日志按 `MBOX_MANAGER_RUNTIME_LOG_RETENTION` 清理；Windows 上被其他 Manager
进程占用的日志会跳过，并在后续清理中重试，不会阻断 Runtime 启动。

Workspace 默认位于当前工作目录的 `.mboxmgr/`，结构如下：

```text
.mboxmgr/
├── data/mboxmgr.db              # Runtime 状态 SQLite 数据库
├── runtimes/{runtime_id}/        # 每个 Runtime 的独属空间（Runtime Home）
│   ├── config/                    # Runtime 独立配置
│   ├── data/                      # Runtime 持久数据
│   ├── logs/                      # stdout/stderr 及轮转日志
│   ├── run/                       # Runtime 运行文件
│   └── temp/                      # Runtime 临时文件
├── run/manager.lock              # 单 Manager 独占锁
└── nginx/                        # 生成配置、PID、日志和临时文件
```

同一 Workspace 同时只能由一个 Manager 使用；需要并行运行开发实例或测试时，必须配置
不同的 `MBOX_MANAGER_WORKSPACE`。

Runtime 创建及 running、paused、stopped、failed 状态变化会写入 SQLite。数据库通过
`PRAGMA user_version` 管理版本并按顺序自动升级；数据库版本高于当前程序支持版本时，
Manager 会拒绝启动。Manager 启动时会把数据库中遗留的 starting、running、paused、
stopping 记录标记为 `interrupted`，并作为只读历史 Runtime 加载，保留状态和日志查询。
旧 Agent Process 不会被接管；是否创建或迁移替代 Runtime 由上层控制面决定。

如果只需要将 Runtime 独属空间映射到外部存储，可仅挂载 Workspace 的 `runtimes/`
子目录，例如 `-v mboxmgr-runtimes:/var/lib/mboxmgr/runtimes`；Manager 数据库、锁和 Nginx
输出仍保留在 Workspace 的其他目录。Kubernetes 同样可将 volume 挂载到
`/var/lib/mboxmgr/runtimes`。

## 测试

```bash
# 运行 Manager 的默认测试集
uv run pytest

# 单独运行 Mock Agent 和前端 Demo 的测试
uv run pytest mock/tests

# 对源码、测试、Mock 和脚本做静态检查
uv run ruff check src tests mock scripts
```
