# MagicBox Platform 项目设计文档

> 使用和测试入口见 [Platform README](../README.md)。

## 文档索引

1. [文档定位](#1-文档定位)
2. [项目定位与运行组件](#2-项目定位与运行组件)
3. [核心资源模型](#3-核心资源模型)
4. [资源作用域与身份](#4-资源作用域与身份)
5. [Agent 与 Revision 版本模型](#5-agent-与-revision-版本模型)
6. [WorkerPool 与 Worker Pod](#6-workerpool-与-worker-pod)
7. [AgentRuntime 字段与绑定所有权](#7-agentruntime-字段与绑定所有权)
8. [Namespace 落点](#8-namespace-落点)
9. [Controller、Dispatcher 与数据面](#9-controllerdispatcher-与数据面)
10. [Registry 与 route](#10-registry-与-route)
11. [Manager 对接](#11-manager-对接)
12. [调度与故障](#12-调度与故障)
13. [校验、错误与安全](#13-校验错误与安全)
14. [验收基线](#14-验收基线)

## 1. 文档定位

本文定义 Platform 组件边界、CRD、身份、Worker 调度、Registry、路由和故障语义。

Manager 的进程与接口契约见 [Manager 接口说明](../../manager/docs/api-boundaries.md)。

## 2. 项目定位与运行组件

Platform 包含两个独立进程：

~~~text
工程/职责名称          二进制与容器运行名       源码入口
MagicBox Controller        mboxctrl                 cmd/controller
MagicBox Dispatcher        mboxdisp                 cmd/dispatcher
~~~

二者共享 CRD、Registry 和状态模型，但部署为独立 Deployment：

- `mboxctrl` 负责 Kubernetes 期望状态收敛，不承载用户请求。
- `mboxdisp` 负责请求时路由和透明流式代理，不创建 Kubernetes 资源。

Worker Runtime Stack 由 `manager` 项目交付：

~~~text
Worker Pod
├── MagicBox Manager :8080       Runtime 管理面
│   └── Agent Runtime 子进程
└── Worker Nginx :8090        Runtime 数据面
~~~

Controller 调用 Manager 的生命周期接口。Dispatcher 将业务请求发送到 Worker Nginx。
Nginx 通过 Manager 的 `/internal/agent-ui/request-context` 查询 Runtime 端口，
再直接转发给 Agent 进程。

## 3. 核心资源模型

第一版使用四个 cluster-scoped CRD：

~~~text
Agent
└── AgentRevision
    └── AgentRuntime
        ├── workerPoolRef ──> WorkerPool
        └── 实际运行位置 ──> Kubernetes Pod name + UID
~~~

各资源职责：

- `Agent`：智能体逻辑身份、服务/运行状态、placement 和参与流量的 Revision。
- `AgentRevision`：版本配置快照；发布后业务配置不可变。
- `AgentRuntime`：某个 Revision 的一个 Runtime 进程及其期望、绑定和观测状态。
- `WorkerPool`：一组 Worker Pod 的模板、容量、伸缩和回收策略。

一句话约束：

> WorkerPool 是池，Kubernetes Pod 是具体 Worker，AgentRuntime 是 Pod 中的进程。

第一版不增加 `AgentAssignment`、`Worker` 或 `WorkerPod` CR。具体 Worker 直接复用 Kubernetes
Pod，避免建立一套与 Pod 重复的身份和生命周期。

## 4. 资源作用域与身份

四个 Platform CRD 都使用 cluster scope，不引入 namespace 身份维度。权威身份如下：

| 对象 | 权威身份 | 第一版创建者 | 含义 |
| --- | --- | --- | --- |
| Agent | `Agent.metadata.name` | Platform 调用方 | agent_id |
| AgentRevision | `AgentRevision.metadata.name` | Platform 调用方或发布流程 | revision_id |
| AgentRuntime | `AgentRuntime.metadata.name` | mboxctrl | runtime_id |
| WorkerPool | `WorkerPool.metadata.name` | Platform 管理员 | worker_pool_id |
| Worker Pod | `Pod.metadata.uid` | Kubernetes | worker_pod_uid |
| Route | `route_id` | mboxdisp | 粘性路由身份 |

### 4.1 metadata.name 是唯一 CR ID

不定义以下重复字段：

~~~text
Agent.spec.agentId
AgentRevision.spec.revisionId
AgentRuntime.status.runtimeId
WorkerPool.spec.workerPoolId
~~~

业务代码需要 CR ID 时统一读取 `metadata.name`。Pod name 用于查询和展示，Pod UID 才是具体
Worker 实例的稳定身份；Pod 重建后即使名称相似，也必须视为新 Worker。

这些 ID 都不是认证凭据。组件间访问仍需要独立内部身份，Agent Process 每次请求仍需验证
最终用户的 Authorization/Cookie。

### 4.2 ID 创建规则

第一版管理操作以 Kubernetes CR/RBAC 为主，因此 Agent、AgentRevision 和 WorkerPool 的名称
由提交 CR 的调用方填写。API Server 保证同一种 cluster-scoped 资源的名称不重复，Webhook/CEL
负责校验格式、引用关系和不可变规则。

强制格式：

~~~text
Agent:           ag-<dns-safe-name>
AgentRevision:   rev-<dns-safe-name>
AgentRuntime:    rt-<ulid-or-random>
WorkerPool:      wp-<dns-safe-name>
~~~

AgentRuntime 由 mboxctrl 创建，使用至少 128 bit 随机值或等价强度的 ULID。Controller 必须
保证 reconcile 重试不会为同一个期望副本创建多个 Runtime。

实现统一位于 `internal/identity`。Webhook 对四类 CR 的名称执行同一规则；Manager Client
发出请求前再次校验 agent_id/runtime_id。已经写入 AgentRuntime.metadata.name 的 ID 在
reconcile 重试时必须复用，不能重新生成。

未来增加 Control API 或 `mboxctl` 后，可以由它们调用统一 ID 生成库再提交 CR，但不改变
`metadata.name` 是权威 ID 的规则。

route_id 由 mboxdisp 使用至少 128 bit 密码学安全随机生成。route_id 只表示粘性路由，不能
作为用户认证或业务授权依据。

## 5. Agent 与 Revision 版本模型

`Agent` 不保存单个 `spec.version`，而通过 `spec.revisions` 引用一个或多个 AgentRevision：

~~~text
spec.servingState             Online / Offline
spec.runtimeState             Running / Paused / Stopped
spec.revisions[]
  revisionRef
  replicas
  trafficWeight
spec.placementPolicy
spec.workerPoolRef

status.observedGeneration
status.activeRevisions
status.readyReplicas
status.conditions
~~~

`trafficWeight` 只影响新 route；已有 route 保持原 Revision。每个 Agent 的有效权重必须满足
明确校验：引用不得重复，参与新流量的权重非负且总和大于零。

AgentRevision 字段：

~~~text
spec.agentRef
spec.version
spec.image
spec.runtimeSpecRef
spec.configRef.name
spec.secretRefs[].name
spec.businessEndpoints
spec.lifecycleState           Draft / Published / Deprecated

status.observedGeneration
status.conditions
~~~

生命周期规则：

- Draft 可以修改业务配置，不接受流量。
- Published 后镜像、Runtime Spec、配置引用和业务入口不可修改。
- Published 可以单向变为 Deprecated，不能回退到 Draft 或 Published。
- Deprecated 不接受新绑定，但可继续留在 Agent 引用中；此时 `trafficWeight` 必须为 0。
- Deprecated 的 replicas 在已有 route 排空前不得降为 0。
- 同一个 Agent 下的业务 `version` 必须唯一。
- 灰度和回滚通过调整 Agent 对旧、新 Revision 的副本和权重完成，不覆盖旧版本。

## 6. WorkerPool 与 Worker Pod

WorkerPool 描述一组同构 Worker Pod 的期望状态，不代表某一个 Pod。

建议字段：

~~~text
spec.managerImage
spec.nginxImage
spec.minReplicas
spec.maxReplicas
spec.capacity.maxRuntimesPerPod
spec.capacity.maxStreamsPerPod
spec.scaleDownPolicy.minIdlePods
spec.scaleDownPolicy.idleTTLSeconds
spec.podTemplate

status.readyPods
status.activePods
status.idlePods
status.drainingPods
status.notReadyPods
status.conditions
~~~

每个 Worker Pod 必须带有归属标签：

~~~text
platform.mbox.local/worker-pool=<WorkerPool.metadata.name>
~~~

Pod 由 mboxctrl 创建，Pod name 可以使用 `generateName`，Pod UID 由 API Server 生成。Controller
在读取创建结果后才能取得 UID，不能在创建请求阶段伪造或预测 Pod UID。

WorkerPool 负责：

- 创建、升级和回收 Worker Pod。
- 定义 Manager/Nginx 镜像、资源、安全上下文和探针。
- 定义每个 Pod 的容量以及池的最小、最大副本数。
- 聚合 Ready、Active、Idle、Draining、NotReady 状态。
- 为 AgentRuntime 调度提供候选 Pod。

WorkerPool 不直接启动 Runtime 进程；选定 Pod 后，由该 Pod 内的 Manager 启动进程。

当前实现幂等创建 workload namespace，并用 `mbox-worker` ServiceAccount 运行双容器 Pod；
默认关闭 ServiceAccount token 自动挂载，并设置 RuntimeDefault seccomp、禁止提权、丢弃
Linux capabilities。Manager
通过 `/internal/healthz` 探测，Nginx 通过 8090 TCP 探测。Running Runtime 总数按
`maxRuntimesPerPod` 换算基础 Pod 需求，再叠加 minIdlePods 并限制在 min/max replicas 内。
Idle 起始时间持久化在 Pod annotation，确保 Controller 重启后仍按 idleTTLSeconds 回收。

## 7. AgentRuntime 字段与绑定所有权

AgentRuntime spec 只保存期望状态和调度约束：

~~~text
spec.agentRef
spec.revisionRef
spec.workerPoolRef
spec.placementPolicy
spec.workerSelector
spec.desiredState
~~~

第一版不开放固定 Worker Pod 请求，避免用户把 Runtime 绑定到可能随时重建的 Pod。

实际调度结果只由 Controller 写入 status：

~~~text
status.phase
status.workerPoolRef
status.workerPodName
status.workerPodUID
status.workerPodIP
status.managerEndpoint
status.dataEndpoint
status.lastError
status.observedGeneration
status.conditions
~~~

### 7.1 Agent 与 Revision 生命周期收敛

Agent Controller 的普通 reconcile 只校验 Revision、观察 Runtime inventory，并执行用户明确
发起的 Agent 批量启停；不会按每个 revision target 的 replicas 自动创建、停止或删除 Runtime。
replicas 是显式预热 Pool 工作流的声明目标，不限制 Route 请求按需创建。Published 且权重大于
零的 Revision 可以接收新 Route；Deprecated Revision 不接收新 Route，已有 Runtime 保留到
管理员显式删除。

AgentRevision 由发布流程创建，Controller 不覆盖版本，而是确认所属 Agent、ConfigMap 和
Secret 可用性并写 Ready Condition。发布后的业务配置不可变，AgentRuntime 的 agentRef 与
revisionRef 同样不可变。回滚通过调整旧 Published Revision 的 trafficWeight，并由显式预热
流程按需使用 replicas，不修改或复用新 Revision 的版本内容。

Agent 或 Revision 仍存在 Runtime 时，删除请求由 webhook/finalizer 拒绝或阻塞，不执行级联
删除。管理员先通过单 Runtime 删除或按 Agent 批量删除显式清空；Runtime finalizer 再完成
Registry remove、Route release、Manager delete。Offline、trafficWeight 和 Deprecated 已
形成控制面约束；Route 选择、粘性、Dormant 和 Released 状态由 Registry/Dispatcher 执行。

示例：

~~~yaml
apiVersion: platform.mbox.local/v1alpha1
kind: AgentRuntime
metadata:
  name: rt-01k-runtime0
spec:
  agentRef: ag-chat
  revisionRef: rev-01k-v2
  workerPoolRef: wp-default
  placementPolicy: PackByRevision
  desiredState: Stopped
status:
  phase: Stopped
  workerPoolRef: wp-default
  workerPodName: wp-default-7b9c8
  workerPodUID: 7fe2d951-0000-0000-0000-000000000000
  workerPodIP: 10.0.0.23
  managerEndpoint: http://10.0.0.23:8080
  dataEndpoint: http://10.0.0.23:8090/agents/ag-chat/runtimes/rt-01k-runtime0/api
~~~

Controller 不得把自动调度结果回写 spec，也不在 status 重复保存 runtime_id。

调度先过滤 namespace、WorkerPool 标签、WorkerSelector、Ready、Draining 和模板 generation，
再同时使用 CRD status reservation、WorkerPool maxRuntimesPerPod 和 Manager capacity。
PackByRevision 按同 Revision 数量、总负载、Pod name 稳定排序；Spread 按总负载、Pod name
稳定排序。Manager 429 会释放未成功的 reservation 后重新选择，不把失败绑定永久留在 status。

## 8. Namespace 落点

第一版采用单一工作负载 namespace：

~~~text
Platform CRD                         cluster-scoped
mboxctrl / mboxdisp                  mboxplatform-system
Worker Pod                           mboxworker-system
Worker ServiceAccount                mboxworker-system
Runtime 使用的 ConfigMap/Secret      mboxworker-system
NetworkPolicy                        mboxworker-system
~~~

工作负载 namespace 由 mboxctrl 参数 `--workload-namespace` 指定，默认 `mboxworker-system`。第一版
不允许单个 Agent 或 WorkerPool 覆盖该值，也不允许跨 namespace 引用。

AgentRevision 的 `configRef` 和 `secretRefs` 第一版只保存名称，Controller 始终从配置的
workload namespace 读取。日志和 Conditions 必须同时记录 namespace、kind、name，避免排障
歧义。未来需要租户隔离时，再单独设计 workloadNamespace 和跨 namespace 授权。

## 9. Controller、Dispatcher 与数据面

Controller 管理四个 CRD、创建 Worker Pod、调度 Runtime、按 agent_id/runtime_id 幂等调用
Manager、同步 Registry，并在故障时重建或迁移 Runtime。

正式业务入口：

~~~text
<METHOD> /agents/{agent_id}/{business_path}
~~~

Dispatcher 不验证用户 Authorization/Cookie，不信任 tenant_id/user_id。Agent 通过
`spec.runtimeAllocationMode` 选择行为：默认 `shared` 按 Revision 权重及 Redis 轮询复用 Ready
Pool Runtime，不创建 Route；`exclusive` 先按 Revision 权重选版本，再原子申请一个由 Route
独占的 AgentRuntime。Runtime Ready 后透明代理到 Worker Nginx，最终业务鉴权由 Agent Process 完成。

为保持业务 body 透明，route_id 不放入必须由 Dispatcher 解析的业务 JSON。第一版使用：

~~~text
请求 Header:  X-Mbox-Route-ID: <existing-route-id>   # 仅 exclusive 可选
响应 Header:  X-Mbox-Route-ID: <resolved-route-id>   # 仅 exclusive 返回
响应 Header:  X-Mbox-Runtime-ID: <selected-runtime-id> # 已选定 Runtime 时返回
~~~

`exclusive` 没有请求 Header 时，Dispatcher 生成 route_id，并在开始流式响应前通过响应 Header
返回；`shared` 忽略并移除 Route Header。Gateway 必须允许该 Header 双向透传。Dispatcher 不向
Runtime SSE body 注入平台私有事件。`X-Mbox-Runtime-ID` 同时适用于 `shared`、`exclusive` 和
显式 Runtime 请求，由 Dispatcher 根据实际选择结果覆盖，不能由客户端或上游 Runtime 伪造。

数据面路径：

~~~text
Gateway
  -> mboxdisp
  -> Worker Nginx /agents/{agent_id}/runtimes/{runtime_id}/api/{path}
  -> Runtime /api/{path}
~~~

各层禁止完整缓冲响应，必须逐块读取、写入并 flush；客户端断开时向下游传播取消。

## 10. Registry 与 route

Redis key 分段必须无歧义编码：

~~~text
mbox:agent:{agent_id}:routing
mbox:agent:{agent_id}:revision:{revision_id}:runtimes
mbox:workerpool:{worker_pool_id}:pods
mbox:workerpod:{worker_pod_uid}:load
mbox:runtime:{runtime_id}:location
  -> {worker_pool_id, worker_pod_name, worker_pod_uid}
mbox:runtime:{runtime_id}:endpoint
  -> {worker_pod_uid, url}
mbox:runtime:{runtime_id}:state
mbox:route:{route_id}
  -> {agent_id, revision_id, version, runtime_id, created_at, last_seen_at}
~~~

Runtime endpoint 必须关联 Pod UID，防止 Pod 重建或 IP 复用后把旧 Runtime 路由到错误实例。

Runtime Registry 是 CRD status 的派生数据，可以在 Redis 清空后重建。route binding 是客户端
会话状态，不能从 CRD 重建；生产 Redis 必须启用 AOF、持久卷和备份，避免丢失稳定 route_id。

阶段六实现约束：

- 动态 key 段统一使用 Base64URL 无填充编码，原始 ID 仅作为 value 保存；
- Runtime identity、state、endpoint、location 和 Revision candidate set 由 Lua 单次原子更新；
- 只有 desiredState、phase、Ready Condition、Pod UID 和 endpoint 全部满足的 Runtime 可入选；
- Agent Controller 同步 servingState/runtimeState/Revision 权重，删除前先写 Offline；
- WorkerPool Controller 同步 Pod UID、状态和已分配 Runtime 数；
- Controller Manager 启动时连接并检查 Redis，保留共享 Redis 的现有路由；
- Agent、Runtime 和 WorkerPool 控制器协调 Kubernetes 当前状态，同步相应的派生 key；
- 第一版连接 standalone Redis endpoint。Redis Cluster 跨 slot 脚本需要重新设计 hash tag，不能
  把当前多 key 原子性直接宣称为 Cluster 兼容。

Route 生命周期：

- Active：成功请求刷新 `idleTimeout`，活动长流由 Dispatcher 周期续租。
- Dormant：空闲到期只改变 Route 状态，保留 route_id、runtime_id 和 AgentRuntime CR，不修改
  Runtime desiredState，也不调用 Manager start/stop。
- Dormant Route 再次请求时仍解析原 runtime_id；Runtime 已由用户显式启动并 Ready 时恢复
  Active，否则返回 HTTP 503、Retry-After 和原 X-Mbox-Route-ID。
- Released：仅由管理员显式释放 Route 或显式删除 Runtime 触发；旧 route_id 返回 HTTP 410。
- 查询、身份校验、续期、休眠、唤醒和释放使用 Lua/事务原子完成，并校验 agent_id、
  revision_id 和 runtime_id；并发请求不能创建替代 Runtime。

多 Dispatcher 副本的 Revision 权重选择和 Route Runtime claim 必须使用共享、原子的 Redis
状态，不能使用各进程互不一致的内存计数器。

共享模式约束：

- 只选择 `allocationMode=Pool` 且已进入 Registry 的 Running Runtime，不得复用 Route Runtime；
- 轮询序号保存在 Redis，多 Dispatcher 副本共享；共享选择不创建 Route 或 Runtime claim；
- 没有 Ready Pool Runtime 时返回 HTTP 503 和 Retry-After，不退化为隐式创建独占 Route。

严格所有权约束：

- 一个 route_id 只能 claim 一个 AgentRuntime；一个 Route allocation AgentRuntime 只能被该
  route_id claim，不能进入其他 route 的候选集；
- Route Runtime 与 Agent replicas 管理的 Pool Runtime 分开收敛，不计入 warm replica 数；
- Route Dormant 后 claim 和 AgentRuntime 均保留；只有显式 release 才释放 claim，且 release
  不改变 Runtime desiredState；
- WorkerPool 按两类 Runtime 的总进程需求扩缩 Pod，仍受 `maxRuntimesPerPod` 和 min/max replicas
  限制。

## 11. Manager 对接

Manager M0 沿用当前契约：

~~~text
GET  /internal/healthz
GET  /internal/capacity
POST /internal/agents/{agent_id}/runtimes
GET  /internal/agents/{agent_id}/runtimes/{runtime_id}
POST /internal/agents/{agent_id}/runtimes/{runtime_id}/stop
POST /internal/agents/{agent_id}/runtimes/{runtime_id}/start
DELETE /internal/agents/{agent_id}/runtimes/{runtime_id}
~~~

`GET .../upstream` 只供 Worker Nginx 使用，不进入 Controller Manager Client。Platform 直接使用
cluster-scoped CR 的全局 ID，Manager 不感知 Kubernetes namespace。

`internal/manager` 按上述现有 JSON 契约实现 health、capacity、create、get、stop 和 logs，
并拒绝响应中与请求不一致的 agent_id/runtime_id。`internal/workernginx` 负责构造正式
`/api/**` 数据路径，拒绝 `/internal/**`、目录穿越、query 和 fragment 注入。

generation、异步创建、restart、drain、readyz、snapshot 和 Manager API 鉴权通过显式
capability/version gate 后续接入，不是 M0 前提。

### 11.1 单 Worker bootstrap 闭环

阶段三在 Controller 启动参数中提供一个固定 Worker：

~~~text
--single-worker-manager-endpoint=http://<worker>:8080
--single-worker-data-endpoint=http://<worker>:8090
~~~

这是 WorkerPool 调度落地前的临时 Worker 来源，不是新的 CRD 字段。Controller 使用
`AgentRuntime.metadata.name` 和 `spec.agentRef` 作为 Manager 的 runtime_id/agent_id；
Running reconcile 先查询 Manager：缺失时 create，存在但停止或失败时使用 start，因此 Manager
重启后可以从 CRD 用同一 runtime_id 重建。
实际观测只写 status，spec 中的 workerPoolRef、selector 和 placementPolicy 不被修改。

Manager 409/422 对应终止重试的 Failed Condition；429、503 和网络错误保持 Pending 并定时
重试。M0 没有 pause 接口，因此 Paused 期望明确标记 UnsupportedDesiredState。显式删除 finalizer
严格执行 Route release、Registry remove、Manager delete、finalizer remove。未配置 Redis 时保留 no-op；
配置 `--redis-address` 后使用阶段六 Redis 实现。

### 11.2 用户显式启停

只有受保护的 Platform 生命周期 API 可以直接表达单 Runtime 启停：

~~~text
POST /internal/runtimes/{runtime_id}/start
POST /internal/runtimes/{runtime_id}/stop
~~~

操作使用 Kubernetes resourceVersion 乐观锁，并可携带 `Idempotency-Key`。原 Agent 批量启停
接口已移除；普通 reconcile、Online/Offline、
Route 请求、空闲扫描和 Worker 回收均不得覆盖单 Runtime desiredState。Agent 与 Runtime
annotation 记录 operation ID、actor、原状态、目标状态、请求时间、幂等键和结果。

## 12. 调度与故障

### 12.1 调度流程

1. 根据 `AgentRuntime.spec.workerPoolRef` 找到 WorkerPool。
2. 列出带有该 Pool 标签的 Ready Pod。
3. 读取每个 Pod UID 对应的容量和 reservation。
4. 按 placement policy 和稳定排序选择 Pod。
5. 通过乐观锁或 reservation 原子占用容量。
6. 把 Pod name、UID、IP 和 endpoints 写入 AgentRuntime status。
7. 使用 agent_id + runtime_id 调用该 Pod 的 Manager。

### 12.2 Pod 重建与迁移

当 Pod UID 与 AgentRuntime status 中记录的不一致时，即使 Pod name 相同，也视为原 Worker
已经消失：

1. 从 Registry 摘除 Runtime。
2. 将 Runtime 标记为 Pending/Reassigning。
3. 释放旧 Pod UID 的 reservation。
4. 选择新 Pod 并更新 status。
5. 在新 Manager 中使用相同 runtime_id 幂等重建进程。

Kubernetes 负责通过探针重启异常 Manager/Nginx 容器；Controller 负责摘除、恢复、重建或
迁移 Runtime；Dispatcher 只负责流量避让，不操作 Pod、进程或 CRD。

## 13. 校验、错误与安全

### 13.1 CRD 校验

第一版至少校验：

- 所有引用的对象存在且类型正确。
- AgentRevision 的 `agentRef` 与 Agent 引用关系一致。
- AgentRuntime 的 `agentRef` 与其 Revision 的 `agentRef` 一致。
- `workerPoolRef` 指向 WorkerPool，不指向 Pod。
- Revision 引用不重复，replicas、权重、容量和 TTL 在明确范围内。
- Published Revision 的业务配置不可修改，生命周期只能单向转换。
- 用户不能通过 spec 或伪造 status 指定自动调度结果。

需要读取旧对象或跨对象判断的规则使用 validating webhook；能由 OpenAPI/CEL 表达的规则优先
放在 CRD schema 中。

### 13.2 错误语义

| 场景 | 语义 |
| --- | --- |
| Manager 身份或 Runtime Spec 冲突 | HTTP 409，终止该次创建并写 Condition |
| Runtime Spec/参数非法 | HTTP 422，修正 spec 前不重试 |
| Manager 容量不足 | HTTP 429，重新调度或等待容量 |
| Manager 暂不可用 | HTTP 503，按退避策略重试 |
| Route Dormant 且 Runtime 尚未 Ready | HTTP 503 + Retry-After + 原 X-Mbox-Route-ID |
| Route 已显式 Released | `route_released` / HTTP 410 |
| 没有 Ready Runtime | 稳定的可重试错误 |
| Runtime 业务 401/403 | 原样返回，不改写为平台鉴权 |

### 13.3 安全边界

管理操作通过 Kubernetes CR/RBAC 或 Controller 的受保护生命周期 API 执行。后者使用独立监听地址
和管理令牌。公开 Gateway 只暴露业务入口。

Controller、Dispatcher、Nginx 使用彼此独立的最小权限内部身份，不能复用或覆盖用户
Authorization。生产需配合最小 RBAC、NetworkPolicy 和 mTLS/独立内部 Header。日志不得记录
Authorization、Cookie、Secret、Runtime 参数敏感值或业务正文。

## 14. 验收基线

- Agent、AgentRevision、AgentRuntime、WorkerPool 四个 CRD 为 cluster-scoped。
- CR 身份只使用 metadata.name，不存在重复 agentId/revisionId/runtimeId/workerPoolId 字段。
- WorkerPool 与 Worker Pod 身份分离，Pod 实例以 UID 为准。
- AgentRevision 发布后业务配置不可变，旧、新 Revision 可并存并支持灰度和回滚。
- 自动调度只修改 AgentRuntime status，并同时记录 WorkerPool、Pod name 和 Pod UID。
- 所有 namespaced 工作负载和配置引用明确落在 `mboxworker-system`。
- Pod 重建或 IP 复用后，旧 Runtime endpoint 不会误路由到新实例。
- Manager 沿用 agent_id + runtime_id，不需要 namespace 改造。
- Runtime Registry 可从 CRD 重建；route binding 不可重建且丢失语义明确。
- 一个 route_id 严格对应一个 Route AgentRuntime，相同 route_id 稳定命中同一 Revision/Runtime。
- route_id 至少 128 bit；idleTimeout 可刷新，到期进入 Dormant 而不是删除 Runtime。
- Dormant Route 保留原 runtime_id；用户显式启动并 Ready 后恢复访问，只有显式 Released 才返回 410。
- 并发首次绑定、权重选择、轮询和续期的原子测试通过。
- route_id 通过 Header 传递，Dispatcher 不解析或修改 Agent 业务 body/SSE 事件。
- 用户 Authorization 经 Gateway、Dispatcher、Nginx 后保持不变。
- 公开业务入口不能执行 Platform 管理操作。
