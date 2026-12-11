# Gateway etcd 安全部署与运维

以下命令在 MagicBox 仓库根目录用 Bash 执行。按目标环境选择流程。每个环境使用独立配置和证书材料目录。

## 文档索引

1. [准备工具与权限](#1-准备工具与权限)
2. [配置统一部署](#2-配置统一部署)
3. [配置独立 Gateway](#3-配置独立-gateway)
4. [新环境直接安装 HTTPS](#4-新环境直接安装-https)
5. [已有 HTTP 环境升级](#5-已有-http-环境升级)
6. [已安全部署后的日常更新](#6-已安全部署后的日常更新)
7. [证书检查、续期和 CA 重置](#7-证书检查续期和-ca-重置)
8. [中断恢复与验收](#8-中断恢复与验收)
9. [新装存储与镜像信任检查](#9-新装存储与镜像信任检查)

## 1. 准备工具与权限

需要 Bash、Python、kubectl 和已配置的 kubeconfig。独立 Gateway 还需要 Helm 3 和 Make。自动初始化通过目标集群的临时 Pod 检查镜像，无需在运维机运行 Docker。

~~~bash
python3 -m pip install -r security/internal/requirements.txt
kubectl config get-contexts
~~~

先核对配置文件中的目标 context 和 namespace。新装初始化要能读取节点、PV、PVC 和 StorageClass，能创建和清理临时 Pod、读取 Pod 日志，并能创建、读取 Secret 和 ConfigMap。静态存储检查还要求集群准入允许指定的只读 hostPath 探测。

旧环境升级、续期和 CA 重置还需要修改工作负载与 Secret、访问集群内 Pod 和使用端口转发的权限。旧环境升级要求 etcd 容器内有 `etcdctl` 和 `etcdutl`。

## 2. 配置统一部署

使用 [常规部署配置示例](../deploy/config/example.yaml)。已有 MagicBox 环境时，沿用部署时的同一份配置。

~~~bash
cp deploy/config/example.yaml deploy/config/site.yaml
export DEPLOY_CONFIG=deploy/config/site.yaml
~~~

新环境先按 [常规部署说明](../deploy/README.md#1-准备环境配置) 填写集群、节点、镜像、网段、存储和 Secret 值。在该配置已有的 `gateway_etcd` 中合并以下字段，保留 `storage_class`、`storage_size` 和 `host_path` 等设置。

~~~yaml
gateway_etcd:
  security:
    mode: secure
  preparation:
    credentials_dir: deploy/config/security/site
~~~

`deploy/config/security/` 已加入 Git 忽略规则。省略 `credentials_dir` 时使用 `deploy/config/security`。多环境时为每个环境指定独立子目录。相对路径以仓库根目录为基准；已有环境只在完整搬迁原有材料后才能更换目录。

填好配置后可先渲染。生成的清单含环境 Secret，应保存在本地。

~~~bash
bash deploy/render.sh "$DEPLOY_CONFIG"
~~~

## 3. 配置独立 Gateway

使用 Helm 管理 Gateway 和 etcd 的环境，先下载 Chart 依赖，再复制 [托管 etcd 配置示例](../gateway/deploy/mboxgw/values-managed.example.yaml)。已有 Helm 环境沿用现有 values，在其中加入 `mboxSecurity` 和 `mboxPreparation`，以保留原来的监听地址、存储与副本数。

~~~bash
make -C gateway deps
mkdir -p security/.local
cp gateway/deploy/mboxgw/values-managed.example.yaml security/.local/gateway-values.yaml
export GATEWAY_VALUES=security/.local/gateway-values.yaml
~~~

修改 `mboxPreparation.context`、`namespace`、`release` 为实际值，保持 `mboxSecurity.mode: secure` 和 `apisix.etcd.enabled: true`。新环境确认已有动态 StorageClass，也可通过 `apisix.etcd.persistence.storageClass` 指定。日常部署使用相同 values 和证书目录。

还需要独立的 Gateway Admin 和 Dispatcher 凭据。已有环境复用当前 Secret。新环境可用以下 Bash 命令生成，示例的 context 和 namespace 必须与 values 一致。需要先创建尚不存在的命名空间。

~~~bash
export KUBE_CONTEXT=kind-mbox-gateway
export GATEWAY_NAMESPACE=mboxgateway-system
kubectl --context "$KUBE_CONTEXT" create namespace "$GATEWAY_NAMESPACE"
~~~

~~~bash
(
  set -euo pipefail
  umask 077
  secret_dir=$(mktemp -d)
  trap 'rm -f -- "$secret_dir/admin" "$secret_dir/viewer" "$secret_dir/token"; rmdir -- "$secret_dir"' EXIT

  openssl rand -hex 32 | tr -d '\n' > "$secret_dir/admin"
  openssl rand -hex 32 | tr -d '\n' > "$secret_dir/viewer"
  openssl rand -hex 32 | tr -d '\n' > "$secret_dir/token"

  kubectl --context "$KUBE_CONTEXT" -n "$GATEWAY_NAMESPACE" create secret generic mboxgw-admin-credentials \
    --from-file=admin="$secret_dir/admin" --from-file=viewer="$secret_dir/viewer"
  kubectl --context "$KUBE_CONTEXT" -n "$GATEWAY_NAMESPACE" create secret generic mboxgw-dispatcher-credentials \
    --from-file=token="$secret_dir/token"
)
~~~

这组命令需要 OpenSSL。若其中一个 Secret 已创建，保留它并只补齐缺失的另一个。etcd 的 CA、服务端证书、成员证书和账号 Secret 由下一节的初始化入口管理。外置 etcd 由其运维方执行初始化、TLS 与账号配置，接入方式见 [外置 etcd 配置](../gateway/docs/deployment.md#3-生产与证书)。

## 4. 新环境直接安装 HTTPS

首次安装需要顺序执行两条命令。第一条自动识别空环境、核对存储、探测镜像信任链并准备 Secret；第二条安装服务并引导 etcd 账号认证。

**统一部署**

~~~bash
bash security/init-security.sh deploy "$DEPLOY_CONFIG" &&
bash deploy/install.sh --config "$DEPLOY_CONFIG"
~~~

**独立 Gateway**

~~~bash
bash security/init-security.sh gateway "$GATEWAY_VALUES" &&
bash gateway/scripts/deploy-secure.sh "$GATEWAY_VALUES"
~~~

独立 Gateway 首次安装完成后，还要写入业务路由。先确认 Dispatcher Service 已就绪，再在独立终端转发 Gateway Admin。下例使用默认 Gateway context 和命名空间。

~~~bash
kubectl --context kind-mbox-gateway -n mboxgateway-system \
  port-forward --address 127.0.0.1 svc/mboxgw-admin 9180:9180
~~~

从仓库根目录的另一个 Bash 终端执行以下命令，使用该环境已有的 Admin Secret。下例的 Dispatcher 地址适用于默认的 Platform 组件部署；若接入常规统一部署，Dispatcher Service 默认端口是 `19080`，应填写实际命名空间和端口。

~~~bash
(
  set -euo pipefail
  export APISIX_ADMIN_URL=http://127.0.0.1:9180
  export DISPATCHER_UPSTREAM=mboxplatform-dispatcher.mboxplatform-system.svc.cluster.local:80
  APISIX_ADMIN_KEY=$(kubectl --context kind-mbox-gateway -n mboxgateway-system \
    get secret mboxgw-admin-credentials -o jsonpath='{.data.admin}' | base64 --decode)
  export APISIX_ADMIN_KEY
  bash gateway/scripts/sync-routes.sh
  bash gateway/scripts/list-routes.sh
)
~~~

确认列表包含 `mbox-agent-business`，再按第 8 节发起 Agent 请求，最后关闭 Admin 端口转发。统一部署的安装脚本会自动同步路由。

初始化成功后才运行安装。脚本检查不通过时应核对报错中的 context、权限、镜像和存储状态。已有数据的环境应按下一节升级。

## 5. 已有 HTTP 环境升级

保留原环境的节点、存储、镜像和凭据设置。将目标配置一次设为 `secure`。管理台和其他管理调用方须提前改用 Platform 的内部管理地址和对应 Token。升级完成后，旧 Gateway 管理路由会被移除，业务网关会拦截外部访问 `/internal/*` 与 `/v1/agents/*`。

安排维护窗口。确保 etcd 成员健康、网络隔离已生效、集群管理和端口转发可用，相关组件没有 HPA。脚本会暂停网关、保存并校验快照、逐成员切换 HTTPS、启用账号认证再恢复网关。升级期间业务会中断。

**统一部署**

~~~bash
bash security/init-security.sh deploy "$DEPLOY_CONFIG"
~~~

**独立 Gateway**

~~~bash
bash security/init-security.sh gateway "$GATEWAY_VALUES"
~~~

旧环境的首次升级由这一条命令完成。配置全程保持 `secure`，中间的 `prepare`、`tls` 阶段由脚本协调。遇到已有自定义账号或没有恢复记录的半迁移状态时，脚本会停止，需要按现场记录处理。

## 6. 已安全部署后的日常更新

沿用原配置、材料目录和集群 Secret。重新执行初始化只核验状态。发布已有安全环境的配置时直接运行对应安装入口。

| 部署方式 | 日常更新命令 |
| --- | --- |
| 统一部署 | `bash deploy/install.sh --config "$DEPLOY_CONFIG"` |
| 独立 Gateway | `bash gateway/scripts/deploy-secure.sh "$GATEWAY_VALUES"` |

需要更换 Gateway 镜像时，先在原配置中填入新镜像。统一部署修改 `images.gateway`；独立 Gateway 修改 `apisix.image.repository` 和 `apisix.image.tag`。建议使用新版本标签。

从原环境的运维机执行对应的镜像信任更新命令，再运行部署入口。镜像信任更新会核对当前集群与 etcd Secret、探测新镜像的有效公共 CA 和摘要。证书集合一致时才更新摘要绑定，保留现有 TLS 证书、账号密码与数据。该命令需要创建探测 Pod 以及创建或更新网关镜像绑定 ConfigMap 的权限。

**统一部署**

~~~bash
bash security/refresh-gateway-image.sh deploy "$DEPLOY_CONFIG" &&
bash deploy/install.sh --config "$DEPLOY_CONFIG"
~~~

**独立 Gateway**

~~~bash
bash security/refresh-gateway-image.sh gateway "$GATEWAY_VALUES" &&
bash gateway/scripts/deploy-secure.sh "$GATEWAY_VALUES"
~~~

信任链变化时，先由运维审核并按 CA 迁移流程处理。镜像摘要与本地记录冲突或缺失时，应核对该环境的历史绑定；保留现有记录和材料。

## 7. 证书检查、续期和 CA 重置

| 操作 | 统一部署 | 独立 Gateway |
| --- | --- | --- |
| 检查本地材料与有效期 | `bash security/check-certs.sh deploy "$DEPLOY_CONFIG"` | `bash security/check-certs.sh gateway "$GATEWAY_VALUES"` |
| 保留 CA，续签叶证书 | `bash security/renew-certs.sh deploy "$DEPLOY_CONFIG"` | `bash security/renew-certs.sh gateway "$GATEWAY_VALUES"` |
| 重建 CA 和证书 | `bash security/reset-ca.sh deploy "$DEPLOY_CONFIG"` | `bash security/reset-ca.sh gateway "$GATEWAY_VALUES"` |

检查命令只读取本地材料与渲染配置。续期保留 CA 和密码，然后逐个重启并检查 etcd 成员。续期需要原 CA 私钥、CA 剩余有效期超过一年及健康的 etcd。

重置 CA 会中断业务，并保留 etcd 数据及账号密码。它适用于 CA 丢失或过期等情况，要求 Kubernetes 管理权限及仍存在的原账号 Secret 和 PVC。多成员环境还要求 StatefulSet 使用 Parallel 管理方式、缩容保留 PVC，且目标组件没有 HPA。

离线准备可在 `init-security.sh` 后加 `--local`。第一次离线准备需要把原 APISIX 公共信任包保存为材料目录中的 `apisix-trusted-ca.crt`；已有可用材料时可以从其中恢复信任链。离线准备只写本地文件。

## 8. 中断恢复与验收

### 8.1. 新环境安装中断

如果 `init-security.sh` 已成功，而后面的安装命令失败，先保留本地材料和集群 Secret。若集群已出现 etcd StatefulSet，使用原配置重跑安装阶段。若安装还没创建 etcd，先查看 Gateway 是否已存在并修正失败原因；准备成功的凭据仍可复用。

~~~bash
bash deploy/install.sh --config "$DEPLOY_CONFIG"
~~~

~~~bash
bash gateway/scripts/deploy-secure.sh "$GATEWAY_VALUES"
~~~

按原部署方式选择一条。若当前存储、镜像绑定或 Secret 与初次初始化时不一致，先核对原配置，再恢复安装。独立 Gateway 安装成功后补做第 4 节的路由同步。

### 8.2. 升级与证书维护中断

| 中断场景 | 保留文件并重试 |
| --- | --- |
| 首次 HTTPS 升级 | 保留 `upgrade.json` 和 `etcd-before-upgrade.db`，修复原因后对原环境重跑 `init-security.sh`。 |
| 证书续期 | 保留 `renewal.json` 及备份，修复原因后重跑 `renew-certs.sh`。 |
| CA 重置 | 保留 `reset.json` 及备份，修复原因后重跑 `reset-ca.sh`。 |

账号创建中断且认证尚未开启时，保留现场和已有密码，由管理员按日志完成受控恢复。锁文件残留时，先确认没有准备、升级或恢复进程正在使用材料目录。

备份材料目录中的 `material.json`、公有信任包、信任记录及恢复文件。`material.json` 含 CA 私钥和账号密码，应限制访问，避免进入 Git、日志或共享工单。

### 8.3. 验收

操作后先按第 7 节用 `check-certs.sh` 核验本地材料，再确认 etcd 和 Gateway 的就绪状态。以下示例使用独立 Gateway 的默认配置。统一部署时，把 context 和命名空间替换为 `cluster.context` 与 `cluster.namespaces.gateway`。

~~~bash
export KUBE_CONTEXT=kind-mbox-gateway
export GATEWAY_NAMESPACE=mboxgateway-system
kubectl --context "$KUBE_CONTEXT" -n "$GATEWAY_NAMESPACE" get statefulset mboxgw-etcd
kubectl --context "$KUBE_CONTEXT" -n "$GATEWAY_NAMESPACE" get pods
kubectl --context "$KUBE_CONTEXT" -n "$GATEWAY_NAMESPACE" rollout status deployment/mboxgw --timeout=5m
~~~

确认 etcd 的 Ready 数与期望副本数一致。再发起真实 Agent 请求检查业务。使用管理台的环境也需要验证内部管理入口和 Token。 [联调验收](../docs/testing.md#3-验收清单)

## 9. 新装存储与镜像信任检查

- **静态存储**。脚本逐节点只读检查 hostPath 或 local 路径。遇到不可达节点、不可读目录、符号链接、遗留 PV 或数据时停止，交由运维确认。
- **动态存储**。脚本解析显式或默认 StorageClass，检查同存储类及相容卷模式的 PV，包括清除了旧 claimRef 的 Available PV。有可疑卷时停止。
- **镜像信任**。探测 Pod 从目标 Gateway 镜像读取公有信任包，不挂载 etcd 数据、私钥或服务账号 Token。镜像摘要保存在信任记录和 `<网关名称>-security-image` ConfigMap，安装沿用该摘要。
- **自定义 CA**。从 Secret、ConfigMap 或 projected 卷读取指定的公共证书键。来源不明确、键缺失、现有与计划证书不一致或包含私钥时停止。已有环境沿用实际生效的信任配置。
