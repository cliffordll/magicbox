# Gateway 部署与验收

除非另有说明，命令从 `gateway/` 执行。

## 文档索引

1. [开发安装](#1-开发安装)
2. [同步路由](#2-同步路由)
3. [生产与证书](#3-生产与证书)
4. [验收入口](#4-验收入口)

## 1. 开发安装

确认当前 kubectl context 指向独立测试集群。安装会创建 Helm release `mboxgw`，
默认命名空间是 `mboxgateway-system`。

```bash
kubectl config current-context
make install-dev
kubectl -n mboxgateway-system rollout status deployment/mboxgw
```

可从 [Dockerfile](../Dockerfile) 构建包含 APISIX DNS 恢复补丁的网关镜像。将镜像加载进
测试集群或发布到可拉取的镜像仓库，再通过 chart 的 `apisix.image` 配置选择它。

## 2. 同步路由

分别在两个终端转发业务和 Admin 服务。Admin 端口只在本机访问。

```bash
kubectl -n mboxgateway-system port-forward svc/mboxgw-gateway 19080:80
```

```bash
kubectl -n mboxgateway-system port-forward svc/mboxgw-admin 9180:9180
```

设置 `APISIX_ADMIN_KEY` 后，在第三个终端执行。默认上游指向
`mboxplatform-dispatcher.mboxplatform-system.svc.cluster.local:80`；需要覆盖时设置
`DISPATCHER_UPSTREAM=host:port`。负载测试可通过 `TRAFFIC_POLICY_FILE` 选择策略。

```bash
export APISIX_ADMIN_URL=http://127.0.0.1:9180
make sync-routes
make list-routes
```

使用真实 Platform 并启用入站网络策略时，应用
[Dispatcher 入站策略](../deploy/network-policy/dispatcher-ingress.yaml)。
自定义 Gateway 命名空间或 release 时同步调整对应选择器。

## 3. 生产与证书

先准备 `mboxgw-admin-credentials`（`admin` 和 `viewer` 键）和
`mboxgw-dispatcher-credentials`（`token` 键），或通过 Helm values 指定其他 Secret 名称。
Admin API 和 etcd 入口保持内部访问。开发配置中的固定测试凭据仅用于隔离集群。

- Chart 管理 etcd 时，参考 [安全部署与维护](../../security/README.md) 完成 TLS、etcd 账号初始化和 Helm 安装。
- 外置 etcd 时，先由 etcd 管理方准备 TLS、凭据及网络访问，再配置
  [外置 etcd 示例](../deploy/mboxgw/values-production.example.yaml) 中的地址、CA、Secret 和 CIDR。
  业务域名启用 TLS 时使用实际证书和 Ingress 配置。

## 4. 验收入口

```bash
make test-dev
make test-ha
make test-capacity
```

以上用例会在隔离集群部署网关和 Mock Dispatcher，并验证流转、限流、容量或滚动更新。
Mock 服务位于 `mboxgateway-test`，其上游由测试脚本显式指定。
清理 Mock 可执行 `make delete-mock`。

接真实 Platform 时，先按 [Platform 验收](../../platform/docs/deployment.md#10-链路与扩缩容验收)
准备 Agent，再通过 Gateway 业务端口重复共享 Runtime、独占 Route 和 SSE 用例。
跨组件的 Route 生命周期测试入口为 `make test-route-runtime`。
