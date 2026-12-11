#!/usr/bin/env bash
set -Eeuo pipefail
if (($# == 0)) || [[ "$1" == --help || "$1" == -h ]]; then
  echo "用法：bash security/check-certs.sh deploy|gateway 环境配置.yaml"
  echo "只检查已有本地证书和材料；不生成、不续期、不访问集群。"
  exit 0
fi
if (($# != 2)); then
  echo "需要两个参数：部署类型和环境配置文件" >&2
  exit 2
fi
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec bash "$SCRIPT_DIR/init-security.sh" "$1" "$2" --check
