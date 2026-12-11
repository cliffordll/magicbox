# 镜像构建与发布脚本

构建、发布和核验命令均在 MagicBox 仓库根目录执行。

## 文档索引

1. [标准构建流程](#1-标准构建流程)
2. [镜像构建命令](#2-镜像构建命令)
3. [构建真实 Agent 后端镜像](#3-构建真实-agent-后端镜像)
4. [构建真实 Agent 网页镜像](#4-构建真实-agent-网页镜像)
5. [发布一对 Worker 镜像](#5-发布一对-worker-镜像)
6. [让新镜像在集群生效](#6-让新镜像在集群生效)
7. [脚本用法与排障](#7-脚本用法与排障)

## 1. 标准构建流程

### 1.1. 确认构建环境

打开 Bash，进入 MagicBox 仓库根目录。Windows 可在已接通 Docker 的 WSL 中执行。需要单独确认 Docker 服务时，可运行下面的命令。

~~~bash
docker info
~~~

Docker 服务需运行 Linux 容器。构建平台由 `PLATFORM` 指定，默认 `linux/amd64`。发布到集群时，按目标节点的架构选择平台。

### 1.2. 确定标签和输出位置

本地试跑可直接使用默认的 `dev` 标签。需要自定义配置且还没有 `images/config.env` 时，复制配置示例。

~~~bash
cp images/config.env.example images/config.env
~~~

按本次任务设置 `TAG`、`PLATFORM`，需要推送再配置 `REGISTRY` 和 `PUSH=true`，并用 `docker login` 登录对应仓库。

### 1.3. 选择目标并构建

到 [镜像构建命令](#2-镜像构建命令) 复制所需目标的命令。`build.sh` 会自动预检、构建所选镜像并生成发布记录。配置 `PUSH=true` 时，脚本会在所选镜像构建和合约检查完成后推送，默认只构建到本地。

### 1.4. 验收并交付

构建成功后，打开 `Image record:` 指向的 `images.tsv`，核对本次的镜像目标、标签和镜像 ID。推送后，也可用仓库摘要定位镜像。失败时从输出的 `Build log:` 找到本次日志。独立预检、重新检查本地镜像和集群核验在 [脚本用法与排障](#7-脚本用法与排障) 统一说明。镜像准备好后，根据 [集群镜像更新](#6-让新镜像在集群生效) 配置对应组件。

### 1.5. 配置参考

| 选项 | 用法 |
| --- | --- |
| `TAG`、`RELEASE_ID` | `TAG` 默认为 `dev`，用于默认镜像标签。`RELEASE_ID` 默认沿用 `TAG`，用于归档目录。 |
| `REGISTRY`、`PUSH` | `REGISTRY` 是仓库前缀，例如 `registry.example.com/team`。`PUSH` 默认为 `false`。各目标也可单独指定完整标签。 |
| `PLATFORM` | 默认 `linux/amd64`。可为目标节点改成单一平台，例如 `linux/arm64`。 |
| `MBOX_SOURCE`、`BUILD_ROOT` | 默认源码为当前仓库根目录，构建记录写到 `images/builds/`。配置内相对路径以 `images/` 为基准。 |
| `IMAGE_RELEASE_CONFIG` | 可从命令行指定另一份本地 Bash 配置。文件中直接赋值的变量会覆盖环境变量。 |
| `ALLOW_DIRTY`、`MIN_FREE_GB` | 默认允许未提交改动，并将 Git 状态写入记录。设为 `ALLOW_DIRTY=false` 时要求 Git 工作区干净。默认不设磁盘下限。 |
| `KUBE_CONTEXT` | 供 `verify.sh --cluster` 选择 Kubernetes context。 |

本地配置和构建记录已加入 Git 忽略规则。仓库凭据由 Docker 管理。

## 2. 镜像构建命令

从仓库根目录复制所需命令。`build.sh` 支持一次传入多个目标。默认镜像标签为 `dev`，发布时使用实际配置的仓库、标签和镜像名。

| 命令 | 默认镜像名 | 用途 |
| --- | --- | --- |
| `bash images/scripts/build.sh all` | mboxctrl、mboxdisp、mboxgw、mboxmonitor、mboxmgr、mboxmgr-nginx | 首次准备完整 Mock 联调环境 |
| `bash images/scripts/build.sh core` | mboxctrl、mboxdisp、mboxgw、mboxmonitor | 统一更新核心服务，沿用现有 Worker 镜像 |
| `bash images/scripts/build.sh worker` | mboxmgr、mboxmgr-nginx | 一起更新 Mock Worker 后端和网页 |
| `bash images/scripts/build.sh controller` | mboxctrl | Platform Controller 与生命周期管理 |
| `bash images/scripts/build.sh dispatcher` | mboxdisp | 请求分发和 Runtime 路由 |
| `bash images/scripts/build.sh gateway` | mboxgw | APISIX 和 DNS 恢复补丁 |
| `bash images/scripts/build.sh monitor` | mboxmonitor | 综合管理台网页、后端和容器内的 kubectl |
| `bash images/scripts/build.sh manager-mock` | mboxmgr | Manager、mmctl 和 Mock Agent 后端 |
| `bash images/scripts/build.sh worker-nginx` | mboxmgr-nginx | Worker Nginx 和 Mock Agent 网页 |

真实 Agent 组合镜像使用 `manager-agent`，需要提供 Agent 基础镜像和容器内的启动路径。 [组合镜像构建命令](#32-基于已有镜像构建组合镜像)

仅变更 Gateway 路由或限流时，按现有的路由同步流程更新配置。 [Gateway 路由同步](../../gateway/docs/deployment.md#2-同步路由)

## 3. 构建真实 Agent 后端镜像

### 3.1. 从 Agent 源码开始

在自己的 Agent 仓库按项目的 Dockerfile 构建基础镜像。基础镜像需要 Python 3.12、`venv` 和可执行的 Agent 启动文件。已有镜像可直接进入 3.2。

~~~bash
docker build -t local-agent:1.2.3 /path/to/your-agent
~~~

基础镜像的启动文件负责将 MagicBox 注入的 ID、端口和工作目录映射到 Agent 的启动参数。Agent 有自己的 Python 环境时，启动文件使用原有解释器路径。 [Runtime 接口契约](../../manager/docs/api-boundaries.md)

### 3.2. 基于已有镜像构建组合镜像

Manager 以子进程启动 Agent，两者需要处在同一个容器文件系统中。把命令里的基础镜像和启动路径替换成实际值。

~~~bash
AGENT_BASE_IMAGE=local-agent:1.2.3 AGENT_ENTRYPOINT=/opt/agent/start.sh bash images/scripts/build.sh manager-agent
~~~

默认产物为 `mbox-mgr:dev`，可通过 `MANAGER_AGENT_IMAGE` 指定完整镜像名。

`AGENT_BASE_IMAGE` 接受本地镜像名、仓库标签或摘要。构建会检查 Manager CLI、Agent 启动文件和虚拟环境。部署时将 Runtime Spec 挂载到 `/etc/mboxmgr/runtime-specs.json`，其 `command` 沿用构建时指定的启动路径。

~~~json
{
  "specs": {
    "agent-runtime-v1": {
      "command": ["/opt/agent/start.sh"]
    }
  }
}
~~~

挂载与启动步骤见 [Manager 部署文档](../../manager/docs/deployment.md)。

## 4. 构建真实 Agent 网页镜像

先按自己的前端项目说明构建静态文件。如果已有包含 `/usr/share/nginx/html/dist/` 的前端镜像，可直接用作下面的 `AGENT_UI_IMAGE`。

从本地静态产物制作前端基础镜像时，构建目录可只包含这个 Dockerfile 和 `dist/` 文件夹。

~~~dockerfile
FROM scratch
COPY dist/ /usr/share/nginx/html/dist/
~~~

~~~bash
docker build -t local-agent-ui:1.2.3 /path/to/frontend-artifacts
docker build \
  -f manager/nginx/Dockerfile.worker \
  --build-arg AGENT_UI_IMAGE=local-agent-ui:1.2.3 \
  -t mboxmgr-nginx:1.2.3 manager
~~~

前端资源和业务请求应能从 Runtime URL 前缀访问。默认 `worker-nginx` 目标构建带 Mock 网页的开发镜像。上面的自定义构建使用 [Worker Nginx Dockerfile](../../manager/nginx/Dockerfile.worker)。

## 5. 发布一对 Worker 镜像

后端与网页一同上线时，可以把两个最终镜像打上同一套发布标签。例如下面的命令沿用已有的 Agent 基础镜像和前端基础镜像。

~~~bash
REGISTRY=registry.example.com/team
TAG=1.2.3
PLATFORM=linux/amd64

RELEASE_ID="$TAG" PLATFORM="$PLATFORM" PUSH=false \
AGENT_BASE_IMAGE="$REGISTRY/agent:$TAG" \
AGENT_ENTRYPOINT=/opt/agent/start.sh \
MANAGER_AGENT_IMAGE="$REGISTRY/mbox-mgr:$TAG" \
bash images/scripts/build.sh manager-agent &&

docker build --platform "$PLATFORM" \
  -f manager/nginx/Dockerfile.worker \
  --build-arg AGENT_UI_IMAGE="$REGISTRY/agent-ui:$TAG" \
  -t "$REGISTRY/mboxmgr-nginx:$TAG" manager &&

docker push "$REGISTRY/mbox-mgr:$TAG" &&
docker push "$REGISTRY/mboxmgr-nginx:$TAG"
~~~

这组示例在本地完成两次构建，再显式推送。若本地 `config.env` 已开启自动推送或设置不同平台，先将两个构建步骤的推送和平台配置对齐。若只更新后端或网页，沿用另一侧已验证的标签或摘要。

## 6. 让新镜像在集群生效

构建和推送完成后，按当前组件的部署入口更新镜像引用。集群需要能拉取对应标签或摘要，使用本地测试集群时也可以由集群的工具导入镜像。

| 产物 | 部署位置 |
| --- | --- |
| Controller、Dispatcher | 分别通过 Platform 部署命令传入 `IMG` 和 `DISPATCHER_IMG`。 [Platform 发布与回滚](../../platform/docs/deployment.md#13-升级和卸载) |
| Gateway | 在 Helm values 中更新 `apisix.image`。 [Gateway 部署和升级入口](../../gateway/docs/deployment.md#1-开发安装) |
| Monitor | 更新部署清单中的容器镜像。 [Monitor 配置与验收](../../monitor/README.md) |
| Manager 和 Worker Nginx | 更新 `WorkerPool.spec.managerImage` 和 `WorkerPool.spec.nginxImage` 中实际变化的镜像；同步核对 Runtime Spec。 [WorkerPool 配置](../../platform/docs/deployment.md#9-创建-workerpool-和-agent) |

镜像更新优先使用新标签或摘要，便于核对实际运行版本并回滚。更新 Worker 后，根据 WorkerPool 状态确认新 Worker 接纳 Runtime、旧 Worker 完成排空。 [Manager 发布与回滚](../../manager/docs/deployment.md#发布与回滚记录)

## 7. 脚本用法与排障

以下示例使用 `worker`，可换成第 2 节中的其他目标。执行时沿用构建时的配置。

### 7.1. preflight.sh 检查构建条件

在准备环境或排查配置时单独执行。它检查目标、Docker 连通性和配置中的磁盘下限。日常执行 `build.sh` 时会自动运行同一套检查。

~~~bash
bash images/scripts/preflight.sh worker
~~~

### 7.2. build.sh 构建和发布

从 [构建命令表](#2-镜像构建命令) 选择目标。正常构建时直接运行这一个脚本。

### 7.3. record.sh 重新记录本地镜像

本地镜像已存在，需要单独记录当前标签、镜像 ID、仓库摘要和当前源码信息时执行。它会生成一份 `inspect.*/images.tsv`。如标签后来被覆盖，用原构建记录核对旧版镜像。

~~~bash
bash images/scripts/record.sh worker
~~~

### 7.4. verify.sh 核验本地镜像或集群

检查本地镜像的 ID、架构和仓库摘要。

~~~bash
bash images/scripts/verify.sh worker
~~~

检查当前 Kubernetes context 下各组件 Pod 请求的镜像和实际的 `imageID`。也可在 `--cluster` 后传入实际的 `images.tsv` 路径，与构建记录对照。

~~~bash
bash images/scripts/verify.sh --cluster
~~~

配置 `KUBE_CONTEXT` 可指定集群。自定义命名空间的配置项见 [配置示例](../config.env.example)。

### 7.5. common.sh 共用函数

其余脚本会自动加载它，统一读取配置、解析构建目标和归档镜像记录。

### 7.6. 常见问题

| 现象 | 检查 |
| --- | --- |
| 找不到 Docker 或预检无法连接 | 确认 Docker 已启动，且当前 Bash 可以运行 `docker info`。 |
| 本地镜像存在但集群拉取失败 | 检查部署标签、仓库登录或拉取凭据，并核对构建平台是否匹配节点。 |
| Manager 组合镜像检查失败 | 确认 Agent 启动文件已在基础镜像内且可执行，并确认 Python 3.12 可创建 `venv`。 |
| 真实网页首页打开但资源 404 | 确认前端基础镜像的 `dist/` 路径和应用的 Runtime URL 前缀。 |
| 需要找失败日志 | 查看构建命令输出的 `build.log` 路径。成功的镜像记录另存为 `images.tsv`。 |

### 7.7. 启动 Mock Manager

可单独在本机启动 Mock Manager 检查服务，以下命令在两个终端运行。

~~~bash
docker run --rm --name mbox-manager-test -p 127.0.0.1:18080:8080 \
  -e MBOX_MANAGER_AGENT_MOCK_ENABLED=true mboxmgr:dev
~~~

~~~bash
docker exec mbox-manager-test mmctl health
~~~
