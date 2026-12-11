#!/usr/bin/env bash
set -Eeuo pipefail
if (($# == 0)) || [[ "$1" == --help || "$1" == -h ]]; then
  echo "用法：bash security/init-security.sh deploy|gateway 环境配置.yaml [--local]"
  echo "自动检测：新环境准备材料；旧 HTTP 环境升级并重启组件；已升级环境只核验。"
  echo "旧环境升级会中断业务，请安排维护窗口；配置目标统一为 mode: secure。"
  echo "--local：只在本地准备。检查已有材料请用 security/check-certs.sh。"
  echo "配置与操作说明：security/README.md。"
  exit 0
fi
case "$1" in
  deploy) action=prepare-deploy ;;
  gateway) action=prepare-gateway ;;
  *) echo "部署类型只能是 deploy 或 gateway" >&2; exit 2 ;;
esac
shift
if (($# == 0)) || [[ "$1" == --help || "$1" == -h ]]; then
  exec bash "${BASH_SOURCE[0]}" --help
fi
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec "${PYTHON_BIN:-python3}" "$SCRIPT_DIR/internal/security_entry.py" "$action" "$@"
