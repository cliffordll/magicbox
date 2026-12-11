#!/usr/bin/env bash
# Usage: bash gateway/scripts/deploy-secure.sh VALUES.yaml
# Only new installs or clusters which have completed per-member migration.
set -Eeuo pipefail
if (($# == 0)) || [[ "$1" == --help || "$1" == -h ]]; then
  echo "用法：bash gateway/scripts/deploy-secure.sh 环境values.yaml"
  echo "安装/更新独立网关；仅用于新装或已完成逐成员迁移的环境。"
  echo "首次先执行 bash security/init-security.sh gateway 环境values.yaml。说明：security/README.md"
  exit 0
fi
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec "${PYTHON_BIN:-python3}" "$SCRIPT_DIR/../../security/internal/security_entry.py" deploy-gateway "$@"
