# MagicBox Gateway

`mboxgw` 是基于 Apache APISIX 的业务入口。它把外部请求交给 Platform Dispatcher，
并提供请求限速、并发保护和流式转发。

## 文档索引

1. [请求链路](#1-请求链路)
2. [开发验证](#2-开发验证)
3. [部署与联调](#3-部署与联调)

## 1. 请求链路

```text
客户端 → mboxgw → mboxdisp → Worker Nginx → Agent Runtime
```

Gateway 默认连接 `mboxplatform-dispatcher.mboxplatform-system.svc.cluster.local:80`，
保留 `X-Mbox-Route-ID` 和鉴权凭据，并由 Agent 处理业务鉴权。生命周期管理使用
Platform 内部入口。接口行为见 [路由契约](docs/routing.md)。

## 2. 开发验证

从 `gateway/` 执行。Windows 可直接运行 Python 单元测试：

```powershell
python -m unittest discover -s tests -p 'test_*.py'
```

Linux 或 CI 环境提供 Bash、GNU Make、Python 和 Helm 后，可检查 JSON、脚本与 Chart：

```bash
make validate
make lint template
```

`make template` 仅渲染 Kubernetes 清单。集群联调步骤见 [部署与验收](docs/deployment.md)。

## 3. 部署与联调

- [Gateway 部署与验收](docs/deployment.md)
- [Gateway 路由契约](docs/routing.md)
- [etcd 安全部署与维护](../security/README.md)
- [Platform 部署与验收](../platform/docs/deployment.md)
