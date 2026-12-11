#!/usr/bin/env python3
"""Internal adapter for the documented deployment entry points; no private material here."""
import argparse
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

try:
    import yaml
except ImportError:
    raise SystemExit('请先安装依赖：python3 -m pip install -r security/internal/requirements.txt') from None

from etcd_security import settings

ROOT = Path(__file__).resolve().parents[2]


def profile(path, gateway=False, prepare=True):
    path = Path(path).resolve()
    raw = yaml.safe_load(path.read_text(encoding='utf-8'))
    if not isinstance(raw, dict):
        raise ValueError('环境配置必须是 YAML 映射')
    etcd = raw.get('gateway_etcd', {})
    if not isinstance(etcd, dict):
        raise ValueError('gateway_etcd 必须是 YAML 映射')
    section = (raw.get('mboxPreparation') if gateway else etcd.get('preparation')) or {}
    if not isinstance(section, dict):
        location = 'mboxPreparation' if gateway else 'gateway_etcd.preparation'
        raise ValueError(f'请配置 {location}；操作说明：security/README.md')
    security = settings(raw.get('mboxSecurity') if gateway else etcd.get('security'))
    if security['mode'] == 'disabled':
        raise ValueError('请显式配置安全模式 mode: secure；已有集群须先阅读迁移说明')

    def text(value, key):
        if not isinstance(value, str) or not value.strip():
            raise ValueError('缺少配置项或不是字符串：' + key)
        def substitute(match):
            found = raw
            for part in match.group(1).split('.'):
                found = found[part]
            if not isinstance(found, str):
                raise ValueError('配置引用必须是字符串：' + key)
            return found
        for _ in range(20):
            updated = re.sub(r'\[\[\s*config\.([\w.-]+)\s*\]\]', substitute, value)
            if updated == value:
                break
            value = updated
        if '[[' in value or 'REPLACE_ME' in value or '\n' in value or '\r' in value:
            raise ValueError('配置项仍有占位符或换行：' + key)
        return value

    cluster = raw.get('cluster', {})
    if not isinstance(cluster, dict):
        raise ValueError('cluster 必须是 YAML 映射')
    result = {'config': str(path), 'environment': text(section.get('environment', path.stem), 'environment'),
              'context': text(section.get('context') if gateway else cluster.get('context'), 'context'),
              'security': security}
    if prepare:
        default_directory = (
            f"security/.local/{result['environment']}" if gateway else 'deploy/config/security'
        )
        directory = Path(text(section.get('credentials_dir', default_directory), 'credentials_dir')).expanduser()
        result['state_dir'] = str(directory if directory.is_absolute() else ROOT / directory)
        result['trust_bundle'] = str(Path(result['state_dir']) / 'apisix-trusted-ca.crt')
    if gateway:
        result['namespace'] = text(section.get('namespace'), 'namespace')
        result['release'] = text(section.get('release', 'mboxgw'), 'release')
    return result


def run(command, env, capture=False, input_text=None, public_error=False):
    result = subprocess.run(command, env=env, cwd=ROOT, text=True, encoding='utf-8',
                            input=input_text, capture_output=capture)
    if result.returncode:
        if public_error and result.stderr:
            # The preparation tool deliberately emits credential-free error messages.
            raise RuntimeError(result.stderr.strip())
        # Rendering diagnostics can contain Secret contents. Keep raw output private.
        raise RuntimeError(f'{Path(command[0]).name} 执行失败（退出码 {result.returncode}）；请检查配置和工具依赖')
    return result.stdout if capture else None


def execute(action, config, local=False, check=False, runner=run, renew=False, reset=False, refresh_image=False):
    gateway = action != 'prepare-deploy'
    if not gateway and not (ROOT / 'deploy/render.sh').is_file():
        raise ValueError('缺少 deploy/render.sh；请检查当前仓库，统一部署说明见 security/README.md。')
    cfg = profile(config, gateway, prepare=action != 'deploy-gateway')
    auto = not (local or check or renew or reset or refresh_image) and action != 'deploy-gateway'
    if (action == 'deploy-gateway' or renew or reset or auto or refresh_image) and cfg['security']['mode'] != 'secure':
        raise ValueError('目标模式必须为 secure；init-security.sh 会自动检测环境并迁移')
    env = dict(os.environ, PYTHON_BIN=Path(sys.executable).as_posix())
    print(f"环境：{cfg['environment']}；目标 context：{cfg['context']}", flush=True)
    with tempfile.TemporaryDirectory(prefix='mbox-security-entry-') as tmp:
        output = Path(tmp)
        security_file = output / 'security.yaml'
        security_file.write_text(yaml.safe_dump(cfg['security']), encoding='utf-8')
        if gateway:
            env['MBOX_ETCD_SECURITY_CONFIG'] = str(security_file)
        if action == 'deploy-gateway':
            runner(['bash', str(ROOT / 'gateway/scripts/secure-upgrade.sh'), cfg['context'],
                    cfg['namespace'], cfg['release'], str(security_file), cfg['config']], env)
            return
        print('读取配置并渲染目标环境……', flush=True)
        if gateway:
            chart = ROOT / 'gateway/deploy/mboxgw'
            raw = runner(['helm', 'template', cfg['release'], str(chart), '-n', cfg['namespace'],
                          '-f', cfg['config'], '--set', 'apisix.etcd.preUpgradeJob.enabled=false'], env, capture=True)
            rendered = runner([sys.executable, str(ROOT / 'gateway/scripts/helm-post-render.py')],
                              env, capture=True, input_text=raw)
            manifest = output / 'mbox.yaml'
            manifest.write_text(rendered, encoding='utf-8')
        else:
            runner(['bash', str(ROOT / 'deploy/render.sh'), cfg['config'], str(output)], env, capture=True)
            manifest = output / 'mbox.yaml'
        command = [sys.executable, str(ROOT / 'security/internal/prepare_etcd_security.py'),
                   '--manifest', str(manifest), '--environment', cfg['environment'],
                   '--context', cfg['context'], '--state-dir', cfg['state_dir'],
                   '--trust-bundle', cfg['trust_bundle']]
        if auto:
            command.append('--auto')
        elif reset:
            command.append('--reset-ca')
        elif renew:
            command.append('--renew')
        elif refresh_image:
            command.append('--refresh-gateway-image')
        elif check:
            command.append('--check')
        elif not local:
            command.append('--apply')
        prepared = runner(command, env, capture=not (renew or reset or auto or refresh_image), public_error=True) or ''
        if auto or refresh_image:
            return
        if reset:
            print('CA 重置完成，etcd 新证书及 APISIX 就绪检查通过；请验证业务。', flush=True)
            return
        if renew:
            print('续期完成：原 CA 和密码保留，证书已更新，etcd 已逐成员重启验证。', flush=True)
            return
        expiry = re.search(r'expiry (\d{4}-\d{2}-\d{2})', prepared)
        if expiry:
            print('证书到期：' + expiry.group(1), flush=True)
    print('材料目录：' + cfg['state_dir'] + '（请备份，勿提交 Git）', flush=True)
    if check:
        print('已有本地材料检查通过，未访问集群。', flush=True)
    elif local:
        print('本地准备完成，未访问集群。联机操作会自动识别新装、升级或已安全部署的环境；流程见 security/README.md。', flush=True)
    else:
        print('Secret 已创建或核对，未更新工作负载。下一步执行部署入口。', flush=True)
    print('操作说明：security/README.md', flush=True)


def main():
    parser = argparse.ArgumentParser(description='内部入口适配器；准备和检查请使用 security/ 下的入口；部署使用原部署入口。')
    parser.add_argument('action', choices=['prepare-deploy', 'prepare-gateway', 'deploy-gateway'])
    parser.add_argument('config', help='环境 YAML；参数从这个文件读取')
    group = parser.add_mutually_exclusive_group()
    group.add_argument('--reset-ca', action='store_true', help='更换 CA，保留数据和密码并重启组件')
    group.add_argument('--refresh-gateway-image', action='store_true', help='核验更新后的网关镜像并记录摘要')
    group.add_argument('--renew', action='store_true', help='续期并更新集群')
    group.add_argument('--local', action='store_true', help='仅本地生成/核验，不访问集群')
    group.add_argument('--check', action='store_true', help='仅检查已有本地材料，不生成、不访问集群')
    args = parser.parse_args()
    if args.action == 'deploy-gateway' and (args.local or args.check or args.renew or args.reset_ca or args.refresh_gateway_image):
        parser.error('部署入口不支持材料准备、证书维护或镜像信任刷新选项')
    execute(args.action, args.config, args.local, args.check, renew=args.renew, reset=args.reset_ca,
            refresh_image=args.refresh_gateway_image)


if __name__ == '__main__':
    try:
        main()
    except (ValueError, RuntimeError, OSError, KeyError) as exc:
        raise SystemExit(str(exc)) from None
