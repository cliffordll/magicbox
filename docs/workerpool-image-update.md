# WorkerPool 镜像更新

## 文档索引

1. [更新机制](#1-更新机制)
2. [发布步骤](#2-发布步骤)
3. [检查与回滚](#3-检查与回滚)

## 1. 更新机制

`WorkerPool.spec.managerImage` 指定 Manager 与 Agent 的组合镜像，`spec.nginxImage` 指定 Worker Nginx 镜像。更新 Pod 模板后，Controller 会识别旧模板的 Worker。仍承载 Runtime 的旧 Worker 进入 `Draining`，空闲旧 Worker 可以重建。

镜像使用固定版本或摘要时，容易核对 Pod 实际运行的镜像。若同一标签指向新镜像，`imagePullPolicy: Always` 只在容器启动时重新检查镜像；常规部署用 `rollout_revisions.worker_pod` 触发 Pod 模板变更。 [WorkerPool 设计](../platform/docs/design.md#6-workerpool-与-worker-pod)

## 2. 发布步骤

1. **准备镜像。** 按后端、网页或整对 Worker 的变更范围构建，并保存镜像摘要及对应 Runtime Spec。 [镜像构建与发布](../images/scripts/README.md)
2. **更新来源配置。** 修改实际环境配置中的 `images.manager` 或 `images.nginx`，核对 Runtime Spec 的路径和依赖。覆盖相同标签时，使用组件更新脚本递增 `rollout_revisions.worker_pod`。
3. **应用并观察。** 按常规部署脚本更新。也可在测试集群更新现有 WorkerPool 观察滚动行为；将最终的镜像和模板配置同步到部署源文件。 [组件更新入口](../deploy/README.md#3-更新组件)

可用下列命令查看 WorkerPool 和 Runtime。

~~~bash
kubectl get workerpool
kubectl get agentruntime -o wide
~~~

## 3. 检查与回滚

确认新 Worker 已 Ready、正在使用预期镜像，旧 Worker 完成排空；对测试 Agent 发起请求复核转发。更新期间关注当前流式请求和 WorkerPool 的可用容量。

回滚时恢复上一组已验证的 Manager、Worker Nginx 镜像和对应 Runtime Spec，再应用部署配置并重新验收。 [Manager 发布与回滚](../manager/docs/deployment.md#发布与回滚记录)
