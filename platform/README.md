# MagicBox Platform

Platform 负责 Kubernetes 上的 Agent 调度、版本和 Runtime 生命周期，以及请求分发。

## 文档索引

1. [组件](#1-组件)
2. [开发与测试](#2-开发与测试)
3. [部署与验收](#3-部署与验收)

## 1. 组件

| 组件 | 职责 |
| --- | --- |
| `mboxctrl` | 调和 `Agent`、`AgentRevision`、`AgentRuntime` 和 `WorkerPool`，维护生命周期和 Redis Registry |
| `mboxdisp` | 按版本和 Route 选择 Runtime，通过 Worker Nginx 转发业务与流式请求 |
| [Manager](../manager/README.md) | 在 Worker 内启动和管理 Agent 进程 |

CRD API Group 为 `platform.mbox.local`，版本为 `v1alpha1`。Platform 与 Worker 使用
`X-Mbox-*` 请求头，Redis Registry 默认使用 `mbox:` 前缀。安装到已有 Kubernetes
集群时，使用 MagicBox 资源和新的 Redis 前缀。

Controller 启用生命周期管理端点时，通过 `MBOX_LIFECYCLE_ADMIN_TOKEN` 提供令牌。Redis
认证使用 `MBOX_REDIS_PASSWORD`。HTTP API、CRD 字段与组件职责见 [设计文档](docs/design.md)。

## 2. 开发与测试

从 `platform/` 执行。项目使用 Go 1.26，Makefile 提供生成、测试和构建入口：

```bash
# 生成 CRD、Webhook、RBAC 和 DeepCopy
make manifests generate

# 运行代码检查和测试
make lint
make test

# 构建 Controller 和 Dispatcher
make build
```

`make test` 使用 Kubernetes API Server 和 etcd 的 envtest 进行 Controller 和 Webhook
测试。完整 envtest 在 Linux 或 CI 上运行。Windows 可先运行普通 Go 测试，避免本机
不支持 envtest 停止控制面的信号。

```powershell
go test -skip '^(TestControllers|TestAPIs)$' ./...
```

Controller、Dispatcher 的容器构建入口为
`Dockerfile.controller`、`Dockerfile.dispatcher`。

## 3. 部署与验收

- [Platform 部署说明](docs/deployment.md)
- [Kind 手动验收和自动化 E2E](docs/deployment.md#11-kind-验收)
- [Manager 与 Runtime 接口](../manager/docs/api-boundaries.md)
