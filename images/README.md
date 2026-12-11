# MagicBox 镜像构建

## 文档索引

1. [快速构建](#1-快速构建)
2. [构建目标](#2-构建目标)
3. [Manager 与真实 Agent 组合镜像](#3-manager-与真实-agent-组合镜像)
4. [记录与核验](#4-记录与核验)
5. [镜像发布脚本](#5-镜像发布脚本)

## 1. 快速构建

在仓库根目录的 Bash 中执行。默认构建六个 Mock 联调镜像，标签为 `dev`，平台为 `linux/amd64`。

~~~bash
bash images/scripts/build.sh all
~~~

需要指定版本、平台或仓库时，按 [标准构建流程](scripts/README.md#1-标准构建流程) 准备配置。

## 2. 构建目标

从 [构建命令表](scripts/README.md#2-镜像构建命令) 选择单个组件或分组，表中列出了命令和对应镜像。

## 3. Manager 与真实 Agent 组合镜像

`manager-agent` 将真实 Agent 和 Manager 打包到同一个镜像。 [组合镜像构建与 Runtime Spec](scripts/README.md#32-基于已有镜像构建组合镜像)

## 4. 记录与核验

构建日志与镜像清单默认保存在 `images/builds/releases/`。 [核验本地或集群镜像](scripts/README.md#74-verifysh-核验本地镜像或集群)

## 5. 镜像发布脚本

| 脚本 | 用途 |
| --- | --- |
| [preflight.sh](scripts/README.md#71-preflightsh-检查构建条件) | 提前检查 Docker 与配置 |
| [build.sh](scripts/README.md#72-buildsh-构建和发布) | 构建镜像、生成记录，按配置推送 |
| [record.sh](scripts/README.md#73-recordsh-重新记录本地镜像) | 单独记录已有的本地镜像 |
| [verify.sh](scripts/README.md#74-verifysh-核验本地镜像或集群) | 核验现有镜像与集群运行版本 |
| [common.sh](scripts/README.md#75-commonsh-共用函数) | 为其他脚本提供配置与目标定义 |
