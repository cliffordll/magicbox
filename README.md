# MagicBox

MagicBox 在 Kubernetes 上部署和管理 Agent Runtime，并通过 Gateway 转发业务请求。Controller 负责调度和生命周期，Manager 在 Worker 内启动 Agent 进程，Monitor 提供统一的状态和操作入口。

## 文档索引

1. [快速开始](#1-快速开始)
2. [模块入口](#2-模块入口)
3. [项目文档](#3-项目文档)

## 1. 快速开始

- 本机调试 Manager 和 Mock Agent，按 [Manager 快速开始](manager/README.md#快速开始) 配置 Windows 或 Linux 环境。
- 在独立测试集群联调整套服务，使用 [Mock 开发部署](deploy/dev/README.md)。
- 部署真实 Agent，先按 [镜像构建](images/README.md) 准备镜像，再按 [常规部署](deploy/README.md) 填写实际环境配置。

## 2. 模块入口

| 目录 | 用途 |
| --- | --- |
| [gateway/](gateway/README.md) | APISIX 业务入口、路由、限流和流式转发 |
| [platform/](platform/README.md) | Controller、Dispatcher、Agent 资源与调度 |
| [manager/](manager/README.md) | Worker 内的 Agent 进程管理、Worker Nginx、`mmctl` 和 `mmweb` |
| [monitor/](monitor/README.md) | Gateway、Platform 与 Manager 的统一监控和管理 |
| [images/](images/README.md) | 构建、发布和核验组件镜像 |
| [security/](security/README.md) | Gateway etcd 认证、TLS 和证书维护 |
| [deploy/](deploy/README.md) | 渲染、安装、组件更新、Runtime 运维和卸载 |

## 3. 项目文档

1. [系统架构](docs/architecture.md)
2. [API 与 Runtime 接入](docs/api.md)
3. [联调与验收](docs/testing.md)
4. [WorkerPool 镜像更新](docs/workerpool-image-update.md)
