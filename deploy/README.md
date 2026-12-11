# MagicBox 部署与运维

本目录提供常规环境的渲染、安装、组件更新和卸载入口。首次体验可使用 [Mock 开发环境](dev/README.md)，它有独立配置和入口。按实际用途选择一套入口和集群。

## 文档索引

1. [准备环境配置](#1-准备环境配置)
2. [渲染与安装](#2-渲染与安装)
3. [更新组件](#3-更新组件)
4. [路由与 Runtime 运维](#4-路由与-runtime-运维)
5. [etcd TLS 与证书](#5-etcd-tls-与证书)
6. [卸载](#6-卸载)

## 1. 准备环境配置

以下命令从仓库根目录使用 Bash 执行。安装机需要 Python 3、kubectl、curl 和 kubeconfig；构建更新镜像时还需要 Docker。Windows 可通过适用的 Linux 环境执行。

~~~bash
python3 -m pip install -r deploy/requirements.txt
cp deploy/config/example.yaml deploy/config/site.yaml
~~~

按实际环境编辑 `deploy/config/site.yaml`。本地配置、凭据目录和生成清单均由 Git 忽略。

| 配置 | 填写方式 |
| --- | --- |
| `cluster.context`、`cluster.nodes` | 使用实际 kubeconfig context 和节点名。platform、gateway、worker 可共用一个节点，也可指定不同节点组。 |
| `cluster.networks` | 填 Pod CIDR 及 Worker 可以访问的服务网段。允许列表只填实际依赖。 |
| `images`、`runtime_specs` | 填可拉取的 Manager、Nginx 和组件镜像，在 Runtime Spec 中指定 Agent 容器内真实存在的启动命令。 |
| `redis`、`gateway_etcd`、`storage` | Redis 和 etcd 可配置 StorageClass。使用静态目录时，目录放在指定共享根路径下；Monitor 的 `ui.host_path` 同样需要可用存储。 |
| `ha`、`worker` | 设置各组件副本数、WorkerPool 容量和扩缩容参数。单节点先使用示例中的单副本设置。 |
| `access`、`secrets` | 填真实 Gateway 公共地址和端口，并为内部管理及 Gateway 配置独立的凭据。 |

支持通过 `[[ config.字段 ]]` 在同一份配置里引用值。真实 Agent 镜像由 Agent 项目构建，组合打包见 [镜像构建说明](../images/scripts/README.md#32-基于已有镜像构建组合镜像)。

## 2. 渲染与安装

先生成清单，检查 CRD、RBAC、镜像、存储、访问地址和 Runtime Spec。

~~~bash
bash deploy/render.sh deploy/config/site.yaml
~~~

默认输出到 `deploy/rendered/site/`，包含 `crds.yaml`、`rbac.yaml`、`mbox.yaml` 和 `runtime-specs.json`。清单可能含 Kubernetes Secret，应保留在本地环境。

核对目标 context 后安装。脚本会重新渲染，检查网络、节点和存储，运行差异检查，应用资源，等组件就绪并同步路由。

~~~bash
bash deploy/install.sh --config deploy/config/site.yaml
~~~

独立覆盖 context 或查询其他选项时使用 `--context` 与 `--help`。

## 3. 更新组件

部署配置中的组件镜像必须和构建配置中的标签一致。真实 Agent 后端和前端使用各自已构建的基础镜像。使用一键构建和发布包装脚本时，在 `images/config.env` 配置 `PUSH=true` 和仓库。

| 操作 | 命令 |
| --- | --- |
| 更新 Controller、Dispatcher、Gateway | `bash deploy/agent-core.sh --config deploy/config/site.yaml` |
| 更新 Manager 与 Agent 的组合镜像 | `bash deploy/agent-runtime.sh --config deploy/config/site.yaml` |
| 更新 Worker Nginx 和真实网页 | `bash deploy/agent-ui.sh --config deploy/config/site.yaml` |
| 同时更新 Agent 后端和网页 | `bash deploy/agent-all.sh --config deploy/config/site.yaml` |

包装脚本检查镜像标签并递增对应的 `rollout_revisions`；安装成功后才写回本地配置。后端使用 `AGENT_BASE_IMAGE` 和 `AGENT_ENTRYPOINT`，前端使用包含静态产物的 `AGENT_UI_IMAGE`，均可在本地镜像配置中填写。Monitor 可按镜像构建手册单独构建，再更新部署配置中的 `images.ui`。回滚时恢复成上一组已验证的镜像和 Runtime Spec，再应用配置。

## 4. 路由与 Runtime 运维

`deploy/routes/` 保存常规环境的业务路由、流量策略和 OpenTelemetry 插件配置。安装自动同步。独立维护时使用 deploy/scripts/sync-routes.sh 和 deploy/scripts/list-routes.sh，先通过内网接通目标 Gateway Admin，再设置 APISIX_ADMIN_URL、APISIX_ADMIN_KEY 和实际 Dispatcher 地址。

~~~bash
bash deploy/runtime.sh --help
~~~

Runtime 运维入口可按 Agent 或 Runtime 定位运行实例及其 Worker，并查询日志。

## 5. etcd TLS 与证书

准备、安装、旧环境迁移和证书维护按 [etcd 安全部署与运维](../security/README.md) 执行。常规部署使用其中的 `deploy` 流程。

## 6. 卸载

使用部署时相同的环境配置。先看选项和数据保留范围，再运行卸载脚本。它会通过生命周期服务清理 Agent 和 Runtime，然后移除集群资源。

~~~bash
bash deploy/uninstall.sh --help
~~~

删除共享存储数据属于单独选项。保留数据时使用默认的卸载行为。
