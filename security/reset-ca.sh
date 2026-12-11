#!/usr/bin/env bash
set -Eeuo pipefail
if (($# == 0)) || [[ "$1" == --help || "$1" == -h ]]; then
  echo "用法：bash security/reset-ca.sh deploy|gateway 环境配置.yaml"
  echo "重建 CA 和证书，保留 etcd 数据及账号密码；会协调重启 etcd 和网关，业务暂时不可用。"
  echo "需要 Kubernetes 管理权限和仍存在的集群 Secret/PVC。中断后执行同一命令继续，不删除恢复文件。"
  exit 0
fi
if (($# != 2)); then
  echo "需要两个参数：部署类型和环境配置文件" >&2
  exit 2
fi
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec bash "$SCRIPT_DIR/init-security.sh" "$1" "$2" --reset-ca
