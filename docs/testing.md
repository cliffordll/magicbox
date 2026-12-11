# 联调与验收

## 文档索引

1. [模块检查](#1-模块检查)
2. [整套开发环境](#2-整套开发环境)
3. [验收清单](#3-验收清单)
4. [故障定位与收尾](#4-故障定位与收尾)

## 1. 模块检查

先按各模块文档安装依赖，再从仓库根目录选择所需命令执行。

| 范围 | 命令 | 说明 |
| --- | --- | --- |
| Manager | `cd manager && uv run pytest` | 进程管理与 Runtime 接口。 [Manager 测试](../manager/README.md#测试) |
| Platform | `make -C platform test` | Controller 与 webhook，依赖 envtest。 [Platform 测试](../platform/README.md#2-开发与测试) |
| Gateway | `make -C gateway lint template` | 路由、Chart 检查和离线渲染。 [Gateway 开发验证](../gateway/README.md#2-开发验证) |
| Monitor | `cd monitor && uv run pytest` | 管理台后端及 API。 [Monitor 验收](../monitor/README.md#4-验收) |
| 部署 | `python3 -m unittest discover -s deploy/tests` | 渲染、路由与安全运维测试。 |

`cd` 示例各自在独立终端从仓库根目录运行。

## 2. 整套开发环境

准备独立 Kubernetes 测试集群，按 [Mock 开发部署](../deploy/dev/README.md) 构建或加载镜像、渲染配置并安装。开发配置用于验证业务和管理链路。常规环境的滚动更新、安全存储和卸载使用 [常规部署](../deploy/README.md) 的配置与入口。

## 3. 验收清单

1. **Gateway。** 调用 Mock Agent 的流式接口，确认返回 SSE。记录 HTTP 状态、Route ID 和 Runtime ID。
2. **Platform。** 确认 Agent 和 Revision 已就绪，Runtime 进入 `Running`，WorkerPool 有可用容量。检查一次多 Worker 调度或扩缩容。
3. **Manager。** 从对应 Worker 查看 Manager 健康和本地 Runtime 状态，并与 AgentRuntime 记录对照。
4. **Monitor。** 分别检查三个组件状态。用操作员停止并恢复测试 Runtime，核对查看账户的权限，再重试业务请求。
5. **独占 Route。** 需要验证持久路由时，按 Platform 的独占 Runtime 示例，确认 503 重试复用 Route ID，休眠与唤醒行为符合契约。 [链路与扩缩容验收](../platform/docs/deployment.md#10-链路与扩缩容验收)
6. **发布运维。** 常规测试环境还应验证 Worker 镜像更新、回滚及带 Runtime 清理的卸载。 [WorkerPool 镜像更新](workerpool-image-update.md) · [卸载入口](../deploy/README.md#6-卸载)

## 4. 故障定位与收尾

| 现象 | 优先检查 |
| --- | --- |
| 连接被拒绝 | 组件监听端口、Pod 状态和端口转发进程 |
| Gateway 502 或 503 | 路由、Dispatcher 就绪、Agent 是否 Online、Runtime 绑定和 Worker 可达性 |
| SSE 请求中断 | 请求 ID、Dispatcher 和 Worker Nginx 日志、Runtime 是否正在排空或重启 |
| Monitor 显示 Manager 状态不可用 | Worker 命名空间、Manager 容量接口和 Pod proxy 权限 |
| Runtime 卡在终止状态 | AgentRuntime 条件、原 Worker UID、Manager 清理状态及 Controller 日志 |

保存镜像标签或摘要、集群 context、已执行场景和结果。镜像构建、离线渲染、本地测试和真实集群各自记录，便于复核。 [Runtime 运维入口](../deploy/README.md#4-路由与-runtime-运维)
