# MagicBox Platform 完整部署手册

本文说明如何在 Kubernetes 部署 Platform，以及如何验收、监控和维护 Controller、Dispatcher 与 Worker。

Gateway 与 Manager 独立部署。Platform 模块构建 Controller（`mboxctrl`）和 Dispatcher（`mboxdisp`）；部署 WorkerPool 前必须准备集群可拉取的 Manager、Worker Nginx 和 Agent 镜像。

## 文档索引

1. [架构与命名空间](#1-架构与命名空间)
2. [部署前提](#2-部署前提)
3. [获取和验证源码](#3-获取和验证源码)
4. [安装 cert-manager](#4-安装-cert-manager)
5. [准备 Redis](#5-准备-redis)
6. [构建并推送镜像](#6-构建并推送镜像)
7. [部署 CRD 和 Controller](#7-部署-crd-和-controller)
8. [部署 Dispatcher](#8-部署-dispatcher)
9. [创建 WorkerPool 和 Agent](#9-创建-workerpool-和-agent)
10. [链路与扩缩容验收](#10-链路与扩缩容验收)
11. [Kind 验收](#11-kind-验收)
12. [监控和排障](#12-监控和排障)
13. [升级和卸载](#13-升级和卸载)
14. [完成检查表](#14-完成检查表)

## 1. 架构与命名空间

| 组件 | 默认位置 | 作用 |
| --- | --- | --- |
| Controller | `mboxplatform-system` | 收敛 CRD、Worker Pod 和 Runtime |
| Dispatcher | `mboxplatform-system` | 创建 route、绑定 Runtime、代理流式请求 |
| Redis | 集群内或外部服务 | 保存 Registry 和 route binding |
| Worker Pod | `mboxworker-system` | 运行 Manager 与 Nginx，承载 Runtime 进程 |

`mboxplatform-system` 是控制面命名空间，`mboxworker-system` 是 Worker 工作负载命名空间，不应合并。四个 Platform CRD 都是 cluster-scoped。

## 2. 部署前提

部署机需要 Git、Go 1.26、GNU Make、Docker、`kubectl`，以及一个目标集群可访问的镜像仓库。目标集群需要 cert-manager 和 standalone Redis；当前版本不支持 Redis Cluster 跨 slot 原子脚本。

定义可替换的部署变量：

```bash
export SOURCE_DIR=$HOME/magicbox/platform
export REGISTRY=registry.example.com/mbox
export TAG=dev
export IMG=$REGISTRY/mboxctrl:$TAG
export DISPATCHER_IMG=$REGISTRY/mboxdisp:$TAG
export REDIS_ADDRESS=redis.mboxplatform-system.svc.cluster.local:6379
```

确认 kubeconfig，避免操作错误集群：

```bash
kubectl config current-context
kubectl cluster-info
kubectl auth can-i create customresourcedefinitions.apiextensions.k8s.io
kubectl auth can-i create clusterroles.rbac.authorization.k8s.io
```

生产环境应使用固定版本 tag 或镜像 digest。私有仓库需提前配置 `imagePullSecret`。

## 3. 获取和验证源码

```bash
git clone https://github.com/cliffordll/magicbox.git $HOME/magicbox
cd $SOURCE_DIR
git checkout <branch-or-tag>
git status --short --branch
```

生成清单、构建和测试命令见 [开发与测试](../README.md#2-开发与测试)。集群验收使用
[独立 Kind 集群](#11-kind-验收)。

## 4. 安装 cert-manager

按 cert-manager 官方方式安装与目标 Kubernetes 兼容的固定版本。以下命令使用 v1.17.4：

```bash
kubectl apply -f https://github.com/cert-manager/cert-manager/releases/download/v1.17.4/cert-manager.yaml
kubectl wait --for=condition=Available deployment/cert-manager \
  -n cert-manager --timeout=180s
kubectl wait --for=condition=Available deployment/cert-manager-webhook \
  -n cert-manager --timeout=180s
```

生产部署前应重新确认版本兼容性，不要盲目升级示例版本。

## 5. 准备 Redis

测试集群可使用仓库提供的无认证 Redis。示例启用 AOF everysec，但使用 emptyDir，仅能验证
容器重启恢复，Pod 重建后数据不保证保留：

```bash
kubectl create namespace mboxplatform-system \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f config/acceptance/redis.yaml
kubectl rollout status deployment/redis \
  -n mboxplatform-system --timeout=120s
```

生产环境应使用 AOF、持久卷、备份和访问控制完善的 standalone Redis。Route 双向绑定不设置
TTL，Redis 数据丢失会破坏稳定 route_id 合同。Controller 和 Dispatcher 必须连接同一个 DB、
使用相同 key prefix。Dispatcher 密码使用固定 Secret：

```bash
kubectl create secret generic mboxplatform-dispatcher-redis \
  -n mboxplatform-system --from-literal=password='<redis-password>'
```

密码通过 `MBOX_REDIS_PASSWORD` 注入，不要写入 ConfigMap、镜像或 Git。Controller 的密码环境变量和 Redis 参数应通过部署 overlay 注入。

## 6. 构建并推送镜像

```bash
cd $SOURCE_DIR
make docker-build IMG=$IMG
make docker-push IMG=$IMG
make docker-build-dispatcher DISPATCHER_IMG=$DISPATCHER_IMG
make docker-push-dispatcher DISPATCHER_IMG=$DISPATCHER_IMG
```

跨架构 Controller 镜像可使用：

```bash
make docker-buildx IMG=$IMG PLATFORMS=linux/amd64,linux/arm64
```

## 7. 部署 CRD 和 Controller

`make deploy` 安装四个 CRD、RBAC、webhook、Certificate 和 Controller。必须先完成这一步，再应用 `WorkerPool`；否则会出现 `no matches for kind WorkerPool`。

```bash
make deploy IMG=$IMG
kubectl wait --for=condition=Established \
  crd/workerpools.platform.mbox.local --timeout=120s
kubectl wait --for=condition=Established \
  crd/agentruntimes.platform.mbox.local --timeout=120s
kubectl -n mboxplatform-system rollout status \
  deployment/mboxplatform-controller-manager --timeout=2m
```

Controller 默认使用 `mboxworker-system`，默认清单没有启用 Redis。测试环境可追加参数：

```bash
kubectl -n mboxplatform-system patch deployment \
  mboxplatform-controller-manager --type=json \
  -p='[{op:add,path:/spec/template/spec/containers/0/args/-,value:--redis-address=redis.mboxplatform-system.svc.cluster.local:6379}]'
kubectl -n mboxplatform-system rollout status \
  deployment/mboxplatform-controller-manager --timeout=2m
```

生产环境应把 `--redis-address`、`--redis-db`、`--redis-key-prefix`、`MBOX_REDIS_PASSWORD`、
`--workload-namespace=mboxworker-system` 和 `--runtime-cleanup-timeout=2m` 固化到 Kustomize
overlay 或发布系统。`runtime-cleanup-timeout` 是单轮清理的时间上限。超时后保留 finalizer，
只核实原 Manager 的结果，不重复发起删除；明确失败后等待手动重试。再次执行 `make deploy`
可能覆盖临时 patch。

Route 空闲休眠由 `--route-idle-timeout` 控制。受保护的生命周期管理 API 默认关闭；需要启用时
设置 `--lifecycle-admin-bind-address=<address>`、`MBOX_LIFECYCLE_ADMIN_TOKEN` 和
`--runtime-deletion-concurrency=<n>`（兼容旧参数，已不再限制删除批次）。该 API 提供 Route/Runtime 显式生命周期、单 Runtime
start/stop、Agent 批量 start/stop、当前统计快照及按 Agent 批量删除，必须只暴露到管理网络。

可信测试环境可追加 `--trusted-worker-network-policy`，并通过
`--control-plane-namespace=<controller-and-dispatcher-namespace>` 指定控制面 namespace。启用后，
动态 Worker Pod 只接受 Controller 到 Manager `8080/TCP`、Dispatcher 到 Nginx `8090/TCP`
的入口，并只保留到 CoreDNS 的出站流量。该模式默认关闭；需要访问外部依赖的业务 Runtime
必须先扩展 egress 策略，不能直接用于通用生产负载。

```bash
kubectl get crd | grep platform.mbox.local
kubectl get pods -n mboxplatform-system
kubectl logs -n mboxplatform-system \
  deployment/mboxplatform-controller-manager -c controller --tail=100
```

Controller rollout 成功只说明控制器 Pod 已就绪，不能代替 CRD 检查。`WorkerPool` 映射错误通常是 CRD 未安装或 kubectl 指向了其他集群。

## 8. 部署 Dispatcher

确认 `config/dispatcher/configmap.yaml` 的 Redis 地址适合目标环境；生产环境应在 overlay 中覆盖。

```bash
make deploy-dispatcher DISPATCHER_IMG=$DISPATCHER_IMG
kubectl rollout status deployment/mboxplatform-dispatcher \
  -n mboxplatform-system --timeout=120s
kubectl get endpoints mboxplatform-dispatcher -n mboxplatform-system
kubectl port-forward -n mboxplatform-system \
  service/mboxplatform-dispatcher 19080:80
```

在另一个终端验证：

```bash
curl -fsS http://127.0.0.1:19080/healthz
curl -fsS http://127.0.0.1:19080/readyz
```

`healthz` 表示进程存活，`readyz` 检查 Redis。Gateway 可转发到集群内地址 `http://mboxplatform-dispatcher.mboxplatform-system.svc.cluster.local`。外部暴露由 Gateway、Ingress 或 Service Mesh 负责。

## 9. 创建 WorkerPool 和 Agent

先将 sample 占位值替换为真实值：

- `WorkerPool.spec.managerImage`：MagicBox Manager 镜像；
- `WorkerPool.spec.nginxImage`：配套 Worker Nginx 镜像；
- `AgentRevision.spec.image`：Agent 镜像或 Manager 可识别的制品；
- `maxRuntimesPerPod`：单个 Pod 可承载的 Runtime 进程数；
- `maxReplicas`：WorkerPool 最大 Pod 数。

资源依赖顺序为 WorkerPool → Agent → AgentRevision。`config/samples` 已按依赖顺序组织，但默认 Agent 是 Offline/Stopped，仅适合 API 校验：

```bash
kubectl apply -k config/samples/
kubectl get workerpools,agents,agentrevisions,agentruntimes
kubectl get pods -n mboxworker-system -w
```

正式发布时，确保 `workerPoolRef` 存在、Revision 为 `Published`、业务端点与镜像一致，再把
Agent 设置为 Online，并通过受保护的生命周期 API 显式启动 Runtime；可发布 Revision 的流量
权重总和应为 100。`runtimeAllocationMode` 默认 `shared`（无状态共享）；有状态一对一必须显式
设置为 `exclusive`。发布 API 会创建或确认一个 Running 的常驻 Pool Runtime。

```bash
curl -X POST \
  -H "Authorization: Bearer ${MBOX_LIFECYCLE_ADMIN_TOKEN}" \
  -H "X-Mbox-Actor: acceptance-admin" \
  -H "Idempotency-Key: start-<agent-id>-01" \
  "http://<lifecycle-admin>/internal/runtimes/<runtime-id>/start"
```

不要手工创建 Route allocation Runtime。以下严格关系只适用于 `exclusive` Agent；首次 Route
由 Dispatcher 排队，Controller 创建专属 AgentRuntime：

```text
一个 route_id <-> 一个 AgentRuntime
```

`shared` Agent 直接在 Ready Pool Runtime 间轮询，不创建 Route。Pool allocation Runtime 不与
Route Runtime 混用。

## 10. 链路与扩缩容验收

通过第 8 节的本地端口转发直接验收 Dispatcher 时，先将 `AGENT_ID` 设置为已发布的 Agent ID 或 slug。示例头提供通常由 Gateway 转发的本地 HTTP 上下文。

默认 `shared` 验收时首次及后续请求都不需要 Route ID，响应也不返回 Route Header。以下为
`runtimeAllocationMode=exclusive` 的一对一验收，首次请求不携带 Route ID：

```bash
curl --no-buffer --request POST \
  --header 'X-Forwarded-Proto: http' \
  --header 'X-Forwarded-Host: 127.0.0.1' \
  --header 'X-Forwarded-Port: 19080' \
  --header 'Authorization: Bearer <user-token>' \
  --header 'Content-Type: application/json' \
  --data '{"message":"hello"}' --dump-header /tmp/mbox-headers \
  "http://127.0.0.1:19080/agents/$AGENT_ID/api/stream"
grep -i '^X-Mbox-Route-ID:' /tmp/mbox-headers
```

Runtime 创建意图写入后 Dispatcher 不在业务请求内等待，立即返回 HTTP 503、
`runtime_provisioning` 和稳定的 `X-Mbox-Route-ID`。即使 Revision 的 `replicas: 0`，只要
Agent 为 Online/Running、Revision 为 Published 且权重大于零，仍会按需创建。重试必须携带该 ID：

```bash
curl --no-buffer --request POST \
  --header 'X-Forwarded-Proto: http' \
  --header 'X-Forwarded-Host: 127.0.0.1' \
  --header 'X-Forwarded-Port: 19080' \
  --header 'X-Mbox-Route-ID: <route-id>' \
  --header 'Authorization: Bearer <user-token>' \
  --header 'Content-Type: application/json' \
  --data '{"message":"continue"}' \
  "http://127.0.0.1:19080/agents/$AGENT_ID/api/stream"
```

验收要求：相同 route 始终命中原 Revision/Runtime；不同 route 不共享 Route Runtime；Gateway
原样透传 route ID、认证头、Cookie、body 和 SSE；Dormant 期间的 503 重试不创建新 route，
也不启动 Runtime；用户显式启动后原 Runtime Ready 且 runtime_id 不变；只有显式 Released
Route 返回 HTTP 410。

以下仅为容量边界示例：验证“每 Pod 5 个进程，第 6 个 route 扩为第二个 Pod”时设置。
正式默认值必须依据 1 vCPU 容量压测结果，并允许修改：

```yaml
spec:
  minReplicas: 1
  maxReplicas: 3
  capacity:
    maxRuntimesPerPod: 5
```

连续创建 6 个不携带 route ID 的请求，并分别保存 503 返回的 ID。前 5 个 route 应对应 5 个不同 Runtime 且位于同一 Worker Pod；第 6 个 route 创建第 6 个 Runtime 并触发第 2 个 Worker Pod。扩容依据是 Runtime 进程需求，不是 HTTP 请求数。

达到 WorkerPool `maxReplicas` 时，Route 和创建意图继续保留，AgentRuntime Condition 会给出
`AtMaxReplicas`、`PoolCapacityExhausted` 或其他可行动的调度原因；Manager 返回 HTTP 429 时
AgentRuntime reason 为 `ManagerCapacityExceeded`。Dispatcher 在这些收敛阶段持续返回
503、`Retry-After` 和同一 Route ID，不创建替代 Runtime。

## 11. Kind 验收

### 11.1. 手动验收清单

以下清单用于独立 Kind 集群。链路与扩缩容的验证步骤见 [第 10 节](#10-链路与扩缩容验收)。

| 文件 | 用途 |
| --- | --- |
| [`mock-acceptance.yaml`](../config/acceptance/mock-acceptance.yaml) | L3 Mock WorkerPool、AgentRevision 和 Agent |
| [`route-runtime.yaml`](../config/acceptance/route-runtime.yaml) | Route 动态创建 Runtime 的独立验收场景 |
| [`redis.yaml`](../config/acceptance/redis.yaml) | 本地验收 Redis |
| [`controller-patch.yaml`](../config/acceptance/controller-patch.yaml)、[`kustomization.yaml`](../config/acceptance/kustomization.yaml) | 本地验收 Controller |

### 11.2. 自动化 E2E

E2E 只能使用专用 Kind 集群，不能指向开发或生产集群：

```bash
export KIND_CLUSTER=mboxplatform-test-e2e
make test-e2e KIND_CLUSTER=$KIND_CLUSTER
```

测试会创建和删除隔离集群，验证严格 route/Runtime 绑定，以及容量为 5 时第 6 个 route 触发第 2 个 Worker Pod。失败后如有遗留：

```bash
kind delete cluster --name $KIND_CLUSTER
```

### 11.3. NetworkPolicy 验收

测试集群必须安装支持 NetworkPolicy 的 CNI；Kind 默认网络若不执行策略，需要先安装测试 CNI。
启用 trusted policy 并创建动态 Worker 后：

```bash
kubectl apply -f test/e2e/testdata/trusted_worker_network_policy_probes.yaml
kubectl wait -n mboxplatform-system --for=condition=Ready pod \
  controller-network-probe dispatcher-network-probe untrusted-network-probe --timeout=2m
WORKER_IP=$(kubectl get pod -n mbox-acceptance -l app.kubernetes.io/name=mbox-worker \
  -o jsonpath='{.items[0].status.podIP}')

# 应成功
kubectl exec -n mboxplatform-system controller-network-probe -- \
  curl -fsS --max-time 3 "http://${WORKER_IP}:8080/internal/healthz"
kubectl exec -n mboxplatform-system dispatcher-network-probe -- \
  curl -sS --max-time 3 -o /dev/null "http://${WORKER_IP}:8090/"

# 应超时或拒绝
kubectl exec -n mboxplatform-system untrusted-network-probe -- \
  curl -fsS --max-time 3 "http://${WORKER_IP}:8080/internal/healthz"
kubectl exec -n mboxplatform-system controller-network-probe -- \
  curl -fsS --max-time 3 "http://${WORKER_IP}:8090/"
kubectl exec -n mboxplatform-system dispatcher-network-probe -- \
  curl -fsS --max-time 3 "http://${WORKER_IP}:8080/internal/healthz"
```

验收后删除 probe：

```bash
kubectl delete -f test/e2e/testdata/trusted_worker_network_policy_probes.yaml
```

### 11.4. 持久 Route Runtime 验收

管理员应依次验证：

1. 创建 Route A，记录 route_id、runtime_id 和 Worker Pod；
2. 等待 idleTimeout，确认 Route 进入 Dormant，AgentRuntime CR、本地记录和绑定仍存在；
3. 确认 Runtime desiredState 和进程状态没有被空闲扫描改变；
4. 用户显式停止原 Runtime，再使用原 X-Mbox-Route-ID 请求，确认持续返回 503、Retry-After
   和原 Route ID，且请求本身不会启动 Runtime；
5. 用户显式启动原 Runtime，Ready 后再次请求成功，runtime_id 不变；不得创建 replacement Runtime；
6. 记录 stop_duration_ms、dormant_duration_ms、restart_duration_ms、
   unavailable_duration_ms 和 client_wait_duration_ms；
7. 重启 Controller、Manager 或 Worker 后重复验证，仍以同一 runtime_id 收敛；
8. 显式 release Route，确认 Runtime 不被删除、不会分配给其他 Route，旧 Route 返回
   410 route_released；
9. 只有显式单 Runtime DELETE 或按 Agent 批量删除才会删除 AgentRuntime。

Route 绑定、Dormant 与 Released 的语义见 [Registry 与 Route](design.md#10-registry-与-route)。

## 12. 监控和排障

```bash
kubectl get pods -n mboxworker-system \
  -l platform.mbox.local/worker-pool=<worker-pool-id> -w
kubectl get agentruntimes \
  -o custom-columns='NAME:.metadata.name,AGENT:.spec.agentRef,ALLOC:.spec.allocationMode,PHASE:.status.phase,WORKER:.status.workerPodName' -w
kubectl get workerpool <worker-pool-id> -o yaml
kubectl logs -n mboxplatform-system \
  deployment/mboxplatform-controller-manager -c controller -f
kubectl logs -n mboxplatform-system deployment/mboxplatform-dispatcher -f
kubectl logs -n mboxworker-system <worker-pod> -c manager -f
kubectl logs -n mboxworker-system <worker-pod> -c nginx -f
```

重点指标包括：

- Route 生命周期：`mbox_route_runtime_pending`、`mbox_route_runtime_provisioned_total`、
  `mbox_route_runtime_reaped_total`、`mbox_route_runtime_provision_errors_total`；
- Runtime 清理：`mbox_runtime_cleanup_duration_seconds`、`mbox_runtime_cleanup_retries_total`、
  `mbox_runtime_cleanup_orphaned_total`；
- 调度与容量：`mbox_runtime_scheduling_failures_total`、`mbox_worker_capacity_issues`。
- RouteRuntime 队列：`mbox_route_runtime_passes_total`、`mbox_route_runtime_item_errors_total`；
  后者按 `list-pending`、`ensure`、`acknowledge`、`check-claim`、`stop-dormant`、
  `wake-runtime` 和 `release-runtime` 等阶段区分。
- Route 恢复：`mbox_route_recovery_transitions_total{outcome}`、
  `mbox_route_recovery_duration_seconds`；恢复 item 错误通过
  `mbox_route_runtime_item_errors_total` 的 `list-recoveries`、`detect-recovery`、
  `begin-recovery` 和 `process-recovery` 阶段区分。

Runtime Pending 时查看 `Ready` Condition 的 reason。Controller 会区分 `NoReadyWorker`、
`WorkerSelectorMismatch`、`AtMaxReplicas`、`PoolCapacityExhausted`、
`ManagerCapacityUnavailable` 和 `ManagerCapacityMismatch`，message 中包含候选 Worker 的排除计数。
WorkerPool 的 `CapacityHealthy` Condition 汇总 Manager capacity 请求失败及 Manager/CR 账本矛盾。

| 现象 | 检查项 |
| --- | --- |
| `no matches for kind WorkerPool` | CRD 是否安装、kubectl 是否指向正确集群 |
| Controller rollout 失败 | 镜像拉取、cert-manager、证书和 Controller 日志 |
| Dispatcher `readyz` 失败 | Redis 地址、密码、DNS 和 NetworkPolicy |
| Runtime 长期 Pending | WorkerPool 上限、Pod Ready、Manager capacity 和镜像 |
| Runtime 长期 Terminating | Runtime Event、清理尝试注解、旧 Worker Pod/UID、Registry 和 `--runtime-cleanup-timeout` |
| WorkerPool 显示 Idle 但 Runtime 不调度 | Runtime reason 与 WorkerPool `CapacityHealthy`；重点检查 `ManagerCapacityMismatch` |
| 第 6 个 route 不扩容 | `maxRuntimesPerPod`、`maxReplicas`、是否使用 6 个不同 route |
| 重试不断创建 Runtime | Gateway/客户端未透传 503 返回的 route ID |

### 12.1. Runtime 对账启用条件

Controller 每 60 秒读取受管 Worker 的 Runtime 清单。默认只检测孤儿，不自动清理。
生产环境确认 Manager 只能由 mboxctrl 创建 Runtime（访问隔离已生效、无直启调用方）后，
才设置 `--exclusive-runtime-management=true`。该参数声明部署前提，不代替访问控制。
允许直启 Runtime 的测试环境保持默认值 `false`。正常删除任务及其超时确认不受此开关影响。

上线验收应验证删除结果待确认时仍保留清理任务，
以及跨 Worker 清理不会影响同一智能体的其他正常实例。

## 13. 升级和卸载

升级前备份 CR、Redis 数据和部署清单，再部署固定的新 tag：

```bash
make deploy IMG=$REGISTRY/mboxctrl:<new-tag>
make deploy-dispatcher DISPATCHER_IMG=$REGISTRY/mboxdisp:<new-tag>
kubectl rollout status -n mboxplatform-system \
  deployment/mboxplatform-controller-manager --timeout=2m
kubectl rollout status -n mboxplatform-system \
  deployment/mboxplatform-dispatcher --timeout=2m
```

卸载前停止入口流量并确认备份。删除 CRD 会删除该类型的全部 CR：

```bash
kubectl delete agents --all --wait=true --timeout=5m
kubectl delete agentruntimes --all --wait=true --timeout=5m
kubectl delete agentrevisions --all --wait=true --timeout=5m
kubectl delete workerpools --all --wait=true --timeout=5m
make undeploy-dispatcher ignore-not-found=true
make undeploy ignore-not-found=true
make uninstall ignore-not-found=true
```

必须在删除 Controller、Worker namespace 或 CRD 前等待 Runtime finalizer 完成。若旧 Worker 已经
消失，Controller 会依据 Pod UID 直接收敛；若 Registry/Manager 持续失联，则在配置期限后记录
`RuntimeCleanupOrphaned` Event 并释放 finalizer，不应手工 patch finalizer 作为常规流程。

Redis、外部镜像、Gateway、Manager 仓库和持久化数据不会自动清理。

## 14. 完成检查表

- [ ] kubeconfig 指向正确集群；
- [ ] cert-manager、webhook 和四个 CRD Ready；
- [ ] Controller 和 Dispatcher Ready 且连接同一个 Redis；
- [ ] WorkerPool 使用真实 Manager/Nginx 镜像；
- [ ] Worker Pod 在 `mboxworker-system` Ready；
- [ ] Agent、Revision、endpoint 和权重正确；
- [ ] 503 返回的 route ID 可被保留并重试；
- [ ] 相同 route 命中相同 Runtime，不同 route 不共享 Runtime；
- [ ] 容量为 5 时第 6 个 route 触发第二个 Worker Pod；
- [ ] 日志、指标、Redis 备份和告警已接入。
