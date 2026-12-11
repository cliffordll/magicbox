#!/usr/bin/env bash
set -Eeuo pipefail
if (($# == 0)) || [[ "$1" == --help || "$1" == -h ]]; then
  echo "用法：bash security/renew-certs.sh deploy|gateway 环境配置.yaml"
  echo "保留 CA 和密码，续期证书、更新集群并逐成员重启 etcd。请安排维护窗口。"
  echo "中途失败可执行同一命令继续；CA 过期或集群不健康时停止，不自动回退。"
  exit 0
fi
if (($# != 2)); then
  echo "需要两个参数：部署类型和环境配置文件" >&2
  exit 2
fi
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec bash "$SCRIPT_DIR/init-security.sh" "$1" "$2" --renew
