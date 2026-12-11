#!/usr/bin/env bash
set -Eeuo pipefail
if (($# == 0)) || [[ "$1" == --help || "$1" == -h ]]; then
  echo "用法：bash security/refresh-gateway-image.sh deploy|gateway 环境配置.yaml"
  echo "检查新网关镜像的信任链并更新镜像摘要绑定。之后用原部署入口更新网关。"
  exit 0
fi
if (($# != 2)); then
  echo "需要两个参数：部署类型和环境配置文件" >&2
  exit 2
fi
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec bash "$SCRIPT_DIR/init-security.sh" "$1" "$2" --refresh-gateway-image
