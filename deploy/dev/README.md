# MagicBox 开发环境部署

在独立测试集群部署 Gateway、Platform、Mock Worker 和 Monitor。统一入口复用各模块的部署定义。

## 文档索引

1. [准备工具与镜像](#1-准备工具与镜像)
2. [配置与渲染](#2-配置与渲染)
3. [安装](#3-安装)
4. [联调验收](#4-联调验收)
5. [运行边界](#5-运行边界)

## 1. 准备工具与镜像

在仓库根目录的 Bash 中执行。需要 Docker、kubectl、Helm 3、curl 和 Python 3.10 或更新版本。Windows 可使用已接通 Docker 的 WSL。渲染只需 kubectl、Helm 和 Python 依赖。

~~~bash
python3 -m pip install -r deploy/dev/requirements.txt
~~~

开发示例默认使用名为 `mbox` 的 Kind 集群及 `dev` 镜像标签。已有独立测试集群时，直接配置对应的 kubeconfig context。需要新建 Kind 集群时，先安装 Kind，再执行：

~~~bash
kind create cluster --name mbox
~~~

构建并加载默认的六个镜像。集群节点也可从镜像仓库拉取，此时在构建和部署配置中指定同一仓库和版本。 [镜像构建文档](../../images/README.md)

~~~bash
bash images/scripts/build.sh all
kind load docker-image --name mbox \
  mboxctrl:dev mboxdisp:dev mboxgw:dev mboxmonitor:dev mboxmgr:dev mboxmgr-nginx:dev
~~~

## 2. 配置与渲染

默认示例可直接用于 `kind-mbox`。自定义集群、镜像版本或命名空间时，复制示例并填写实际值。

~~~bash
cp deploy/dev/config/dev.example.yaml deploy/dev/config/dev.local.yaml
bash deploy/dev/render.sh deploy/dev/config/dev.local.yaml
~~~

也可以直接运行 `bash deploy/dev/render.sh` 渲染默认示例。输出位于 `deploy/rendered/dev/`。查看 `10-platform.yaml`、`20-workers.yaml`、`30-monitor.yaml` 和 `40-gateway.yaml` 中各层的镜像和服务。`gateway-route.json` 记录实际 Dispatcher 上游。`mbox.yaml` 是汇总预览；安装时走下一节入口，由 Helm 管理 Gateway release。

渲染无需 Kubernetes 集群。Gateway Chart 依赖缺失时，Helm 会在临时目录下载锁定版本。

## 3. 安装

先核对目标测试集群。使用默认配置时执行：

~~~bash
kubectl config get-contexts kind-mbox
bash deploy/dev/install.sh
~~~

使用上节复制的配置时执行：

~~~bash
bash deploy/dev/install.sh --config deploy/dev/config/dev.local.yaml
~~~

以配置中的 `cluster.context` 为准，也可用 `--context` 覆盖。安装入口会重新渲染，准备命名空间与凭据，等待 Platform 的 CRD 和服务就绪，再应用 Mock Worker 与 Monitor，最后部署 Gateway 并通过本机转发同步路由。重复执行会沿用已有 Secret。部署会应用配置中声明的期望状态。

## 4. 联调验收

下面的地址和命名空间对应默认配置。使用自定义配置时改成实际值。

先查看 Mock Agent、WorkerPool 和 Runtime。

~~~bash
kubectl --context kind-mbox get agent ag-mock-acceptance
kubectl --context kind-mbox get workerpool wp-mock-acceptance
kubectl --context kind-mbox get agentruntime
~~~

在一个终端转发 Gateway，等 Runtime 进入 `Running` 后，再在另一个终端发送 Mock 请求。

~~~bash
kubectl --context kind-mbox -n mboxgateway-system port-forward svc/mboxgw-gateway 19080:80
~~~

~~~bash
curl --fail --no-buffer http://127.0.0.1:19080/agents/ag-mock-acceptance/api/stream \
  -H 'Content-Type: application/json' \
  -H 'Authorization: Bearer mock-dev' \
  --data '{"message":"hello"}'
~~~

预期收到 Mock Agent 的 SSE 流。需要检查网页时，也可以从 Monitor 的 Runtime 详情打开对应的 Runtime URL。

在独立终端转发 Monitor，再打开 [MagicBox 综合管理台](http://127.0.0.1:8070/)。

~~~bash
kubectl --context kind-mbox -n mboxmonitor-system port-forward svc/mboxmonitor 8070:8070
~~~

通过以下命令查看对应登录密码，按需执行。

~~~bash
kubectl --context kind-mbox -n mboxmonitor-system get secret mbox-monitor-access \
  -o jsonpath='{.data.viewer}' | base64 -d
~~~

~~~bash
kubectl --context kind-mbox -n mboxmonitor-system get secret mbox-monitor-access \
  -o jsonpath='{.data.operator}' | base64 -d
~~~

用 `viewer` 检查 Gateway、Platform、Manager 的状态。启用 `monitor.management` 时，用 `operator` 在 Agent 管理页停止 Mock Agent 的 Runtime，确认进入 `Stopped`；再启动并等待恢复为 `Running`。最后重发 Gateway 请求，确认重新收到 SSE。

## 5. 运行边界

- 本入口用于一套独立开发集群，采用内置 Mock Agent、临时 Redis 和 Monitor 存储。Gateway 与 Monitor 默认通过本机端口转发访问。
- 安装会创建用于测试的凭据并存入 Kubernetes Secret。渲染目录仅作为本地预览，可能包含 Chart 生成的 etcd Secret。
- 生产环境的 Gateway etcd TLS 和证书维护使用 [Gateway 安全运维入口](../../security/README.md)。生产 Platform 的 webhook、证书和容量设置见 [Platform 部署说明](../../platform/docs/deployment.md)。
