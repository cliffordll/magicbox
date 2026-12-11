"""Render and install MagicBox's development stack from component assets."""

from __future__ import annotations

import argparse
import base64
import contextlib
import json
import os
from pathlib import Path
import queue
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
import threading

import yaml

ROOT = Path(__file__).resolve().parents[2]
GATEWAY = ROOT / "gateway"
PLATFORM = ROOT / "platform/config"
DEFAULT_NS = {
    "platform": "mboxplatform-system", "gateway": "mboxgateway-system",
    "worker": "mbox-agent-runtime", "monitor": "mboxmonitor-system",
}
IMAGE_NAMES = {
    "controller": "mboxctrl", "dispatcher": "mboxdisp", "gateway": "mboxgw",
    "monitor": "mboxmonitor", "manager": "mboxmgr", "nginx": "mboxmgr-nginx",
}
CHART = GATEWAY / "deploy/mboxgw"
RELEASE = "mboxgw"
PYTHON_ENV = {**os.environ, "PYTHON_BIN": sys.executable}
KUBECTL = os.environ.get("KUBECTL", "kubectl")
HELM = os.environ.get("HELM", "helm")
ADMIN_SECRET = "mboxgw-admin-credentials"
DISPATCH_SECRET = "mboxgw-dispatcher-credentials"
LIFECYCLE_SECRET = "mbox-lifecycle-admin"
MONITOR_SECRET = "mbox-monitor-access"


def run(args, *, input_text=None, capture=False, env=None):
    return subprocess.run(
        [str(arg) for arg in args], check=True, input=input_text, capture_output=capture,
        text=True, encoding="utf-8", env=env,
    ).stdout


def yaml_documents(data):
    return [obj for obj in yaml.safe_load_all(data) if obj is not None]


def dump(objects):
    return yaml.safe_dump_all(objects, sort_keys=False, allow_unicode=True, explicit_start=True)


def load_profile(path):
    profile = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(profile, dict):
        raise ValueError("Deployment configuration must be a YAML mapping")
    sections = {
        "cluster": {"context", "namespaces"},
        "images": {"registry", "tag", *IMAGE_NAMES},
        "gateway": {"public_port"},
        "worker": {"min_replicas", "max_replicas"},
        "monitor": {"management"},
    }
    if profile.keys() - sections.keys():
        raise ValueError(f"Unknown sections: {', '.join(sorted(profile.keys() - sections.keys()))}")
    for name, keys in sections.items():
        data = profile.setdefault(name, {})
        if not isinstance(data, dict) or data.keys() - keys:
            raise ValueError(f"Invalid settings in {name}")
    settings = profile["cluster"].get("namespaces", {})
    if not isinstance(settings, dict) or settings.keys() - DEFAULT_NS.keys():
        raise ValueError("Invalid cluster.namespaces")
    namespaces = {**DEFAULT_NS, **settings}
    if any(
        not isinstance(value, str) or not re.fullmatch(r"[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?", value)
        for value in namespaces.values()
    ) or len(set(namespaces.values())) != len(namespaces):
        raise ValueError("Use four distinct Kubernetes namespace names")

    image_settings = profile["images"]
    registry, tag = image_settings.get("registry", ""), image_settings.get("tag", "dev")
    if not isinstance(registry, str) or not isinstance(tag, str):
        raise ValueError("images.registry and images.tag must be strings")
    prefix = registry.rstrip("/") + "/" if registry else ""
    images = {key: image_settings.get(key, f"{prefix}{name}:{tag}")
              for key, name in IMAGE_NAMES.items()}
    for key, value in images.items():
        if not isinstance(value, str) or not re.fullmatch(r"[a-z0-9][a-z0-9._:/-]*:[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}", value):
            raise ValueError(f"images.{key} must be an image name with an explicit tag")
    if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}", tag):
        raise ValueError("Invalid images.tag")
    port = profile["gateway"].get("public_port", 19080)
    minimum = profile["worker"].get("min_replicas", 1)
    maximum = profile["worker"].get("max_replicas", 2)
    if type(port) is not int or not 1 <= port <= 65535:
        raise ValueError("gateway.public_port must be an integer between 1 and 65535")
    if type(minimum) is not int or type(maximum) is not int or not 1 <= minimum <= maximum <= 10000:
        raise ValueError("worker replicas must satisfy 1 <= min_replicas <= max_replicas <= 10000")
    management = profile["monitor"].get("management", True)
    if type(management) is not bool:
        raise ValueError("monitor.management must be true or false")
    context = profile["cluster"].get("context")
    if context is not None and (not isinstance(context, str) or not context.strip()):
        raise ValueError("cluster.context must be a nonempty string")
    return namespaces, images, port, minimum, maximum, management, context


def find(objects, kind, name):
    return next(obj for obj in objects if obj["kind"] == kind and obj["metadata"]["name"] == name)


def relocate(data, source, target):
    if isinstance(data, dict):
        for key, value in data.items():
            if key == "namespace" and value == source:
                data[key] = target
            elif isinstance(value, str) and f".{source}.svc." in value:
                data[key] = value.replace(f".{source}.svc.", f".{target}.svc.")
            else:
                relocate(value, source, target)
    elif isinstance(data, list):
        for index, value in enumerate(data):
            if isinstance(value, str) and f".{source}.svc." in value:
                data[index] = value.replace(f".{source}.svc.", f".{target}.svc.")
            else:
                relocate(value, source, target)


def env(name, value):
    return {"name": name, "value": value}


def secret_env(name, secret, key):
    return {"name": name, "valueFrom": {"secretKeyRef": {"name": secret, "key": key}}}


def platform_manifests(namespaces, images, management):
    control = yaml_documents(run([KUBECTL, "kustomize", PLATFORM / "acceptance"], capture=True))
    dispatcher = yaml_documents(run([KUBECTL, "kustomize", PLATFORM / "dispatcher"], capture=True))
    redis = yaml_documents((PLATFORM / "acceptance/redis.yaml").read_text(encoding="utf-8"))
    platform = [item for item in control + dispatcher + redis if item["kind"] != "Namespace"]
    relocate(platform, DEFAULT_NS["platform"], namespaces["platform"])

    ctrl = find(platform, "Deployment", "mboxplatform-controller-manager")
    container = ctrl["spec"]["template"]["spec"]["containers"][0]
    container["image"] = images["controller"]
    container["imagePullPolicy"] = "IfNotPresent"
    for index, arg in enumerate(container["args"]):
        if arg.startswith("--workload-namespace="):
            container["args"][index] = f"--workload-namespace={namespaces['worker']}"
        if arg.startswith("--control-plane-namespace="):
            container["args"][index] = f"--control-plane-namespace={namespaces['platform']}"
    if management:
        container["args"].append("--lifecycle-admin-bind-address=:18082")
        container["env"].append(secret_env("MBOX_LIFECYCLE_ADMIN_TOKEN", LIFECYCLE_SECRET, "token"))
        container["ports"].append({"name": "lifecycle", "containerPort": 18082})
        lifecycle = yaml.safe_load((PLATFORM / "default/lifecycle_service.yaml").read_text(encoding="utf-8"))
        lifecycle["metadata"].update(name="mboxplatform-lifecycle", namespace=namespaces["platform"])
        platform.append(lifecycle)

    dispatch = find(platform, "Deployment", "mboxplatform-dispatcher")
    dispatch["spec"]["replicas"] = 1
    dispatch["spec"]["template"]["spec"]["containers"][0]["image"] = images["dispatcher"]
    redis_pod = find(platform, "Deployment", "redis")["spec"]["template"]["spec"]
    redis_pod["securityContext"] = {
        "runAsNonRoot": True, "runAsUser": 999, "runAsGroup": 999, "fsGroup": 999,
        "seccompProfile": {"type": "RuntimeDefault"},
    }
    redis_pod["containers"][0]["securityContext"] = {
        "allowPrivilegeEscalation": False, "capabilities": {"drop": ["ALL"]},
    }
    ingress = yaml.safe_load(
        (GATEWAY / "deploy/network-policy/dispatcher-ingress.yaml").read_text(encoding="utf-8")
    )
    ingress["metadata"]["namespace"] = namespaces["platform"]
    ingress["spec"]["ingress"][0]["from"][0]["namespaceSelector"]["matchLabels"][
        "kubernetes.io/metadata.name"
    ] = namespaces["gateway"]
    platform.append(ingress)
    if management:
        platform.append({
            "apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
            "metadata": {"name": "mboxplatform-controller-ingress", "namespace": namespaces["platform"]},
            "spec": {
                "podSelector": {"matchLabels": {"control-plane": "controller-manager"}},
                "policyTypes": ["Ingress"], "ingress": [
                    {"from": [{"namespaceSelector": {"matchLabels": {
                        "kubernetes.io/metadata.name": namespaces["monitor"]
                    }}, "podSelector": {"matchLabels": {"app": "mboxmonitor"}}}],
                     "ports": [{"port": 18082}]},
                ],
            },
        })
    return platform


def worker_manifests(images, minimum, maximum):
    objects = yaml_documents((PLATFORM / "acceptance/mock-acceptance.yaml").read_text(encoding="utf-8"))
    pool = find(objects, "WorkerPool", "wp-mock-acceptance")
    spec = pool["spec"]
    spec.update(managerImage=images["manager"], nginxImage=images["nginx"],
                minReplicas=minimum, maxReplicas=maximum)
    for container in spec["podTemplate"]["spec"]["containers"]:
        container["image"] = images[container["name"]]
        if container["name"] == "manager":
            mock = next(item for item in container["env"] if item["name"] == "MBOX_MANAGER_AGENT_MOCK_ENABLED")
            # Platform owns the Runtime lifecycle. Avoid starting a second standalone demo instance.
            mock["value"] = "false"
    agent = find(objects, "Agent", "ag-mock-acceptance")
    agent["spec"].update(servingState="Online", runtimeState="Running")
    agent["spec"]["revisions"][0]["replicas"] = 1
    revision = find(objects, "AgentRevision", "rev-agent-mock-acceptance-v1")
    revision["spec"]["image"] = images["manager"]
    return [pool, agent, revision]


def monitor_manifests(namespaces, images, port, management):
    objects = yaml_documents((ROOT / "deploy/dev/templates/monitor.yaml").read_text(encoding="utf-8"))
    for obj in objects:
        if obj["kind"] in {"Service", "ServiceAccount", "Deployment"}:
            obj["metadata"]["namespace"] = namespaces["monitor"]
        if obj["kind"] in {"Role", "RoleBinding"}:
            obj["metadata"]["namespace"] = namespaces["worker"]
        for subject in obj.get("subjects", []):
            subject["namespace"] = namespaces["monitor"]
    deployment = find(objects, "Deployment", "mboxmonitor")
    container = deployment["spec"]["template"]["spec"]["containers"][0]
    container["image"] = images["monitor"]
    public_url = f"http://127.0.0.1:{port}"
    gateway_url = f"http://mboxgw-gateway.{namespaces['gateway']}.svc.cluster.local"
    container["env"].extend([
        env("MBOX_MONITOR_WORKER_NAMESPACE", namespaces["worker"]),
        env("MBOX_MONITOR_PLATFORM_NAMESPACE", namespaces["platform"]),
        env("MBOX_MONITOR_GATEWAY_NAMESPACE", namespaces["gateway"]),
        env("MBOX_MONITOR_DEFAULT_GATEWAY_URL", gateway_url),
        env("MBOX_MONITOR_RUNTIME_UI_BASE_URL", public_url),
        secret_env("MBOX_MONITOR_VIEWER_PASSWORD", MONITOR_SECRET, "viewer"),
    ])
    if management:
        lifecycle_url = f"http://mboxplatform-lifecycle.{namespaces['platform']}.svc.cluster.local"
        container["env"].extend([
            env("MBOX_MONITOR_CLUSTER_WRITE_ENABLED", "true"),
            env("MBOX_MONITOR_PLATFORM_LIFECYCLE_URL", lifecycle_url),
            secret_env("MBOX_MONITOR_OPERATOR_PASSWORD", MONITOR_SECRET, "operator"),
            secret_env("MBOX_MONITOR_PLATFORM_LIFECYCLE_TOKEN", LIFECYCLE_SECRET, "token"),
        ])
        find(objects, "ClusterRole", "mboxmonitor-read")["rules"].append({
            "apiGroups": ["platform.mbox.local"], "resources": ["workerpools"], "verbs": ["patch"]
        })
        find(objects, "Role", "mboxmonitor-worker")["rules"].append({
            "apiGroups": [""], "resources": ["pods"], "verbs": ["delete"]
        })
    return objects


def render_gateway_values(namespaces, image, port):
    repository, tag = image.rsplit(":", 1)
    values = yaml.safe_load((CHART / "values-dev.yaml").read_text(encoding="utf-8"))
    values["adminCredentials"] = {"create": False, "secretName": ADMIN_SECRET}
    values["dispatcherCredentials"] = {"create": False, "secretName": DISPATCH_SECRET}
    values["networkPolicy"]["dispatcherNamespace"] = namespaces["platform"]
    config = yaml.safe_load((CHART / "values.yaml").read_text(encoding="utf-8"))
    extra = config["apisix"]["extraEnvVars"]
    next(item for item in extra if item["name"] == "MBOX_PUBLIC_PORT")["value"] = str(port)
    values["apisix"].update(
        image={"repository": repository, "tag": tag, "pullPolicy": "IfNotPresent"}, extraEnvVars=extra,
    )
    return values


def copy_chart(workspace):
    chart = workspace / "mboxgw"
    shutil.copytree(CHART, chart)
    dep = yaml.safe_load((chart / "Chart.lock").read_text(encoding="utf-8"))["dependencies"][0]
    archive = chart / "charts" / f"{dep['name']}-{dep['version']}.tgz"
    if not archive.is_file():
        archive.parent.mkdir(exist_ok=True)
        run([HELM, "pull", dep["name"], "--repo", dep["repository"], "--version", dep["version"],
             "--destination", archive.parent])
    return chart


def render(workspace, output, config):
    namespaces, images, port, minimum, maximum, management, _ = config
    chart = copy_chart(workspace)
    foundation = [
        {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": name}}
        for name in namespaces.values()
    ]
    find(foundation, "Namespace", namespaces["platform"])["metadata"]["labels"] = {
        "pod-security.kubernetes.io/enforce": "restricted"
    }
    platform = platform_manifests(namespaces, images, management)
    worker = worker_manifests(images, minimum, maximum)
    monitor = monitor_manifests(namespaces, images, port, management)
    values = render_gateway_values(namespaces, images["gateway"], port)
    values_path = workspace / "gateway-values.yaml"
    values_path.write_text(yaml.safe_dump(values, sort_keys=False), encoding="utf-8")
    raw = run([HELM, "template", RELEASE, chart, "--namespace", namespaces["gateway"], "-f", values_path],
              capture=True)
    rendered = run([sys.executable, GATEWAY / "scripts/helm-post-render.py"],
                   input_text=raw, capture=True)
    gateway = yaml_documents(rendered)
    gateway_deployment = find(gateway, "Deployment", "mboxgw")
    containers = gateway_deployment["spec"]["template"]["spec"]["containers"]
    if not any(item["image"] == images["gateway"] for item in containers):
        raise ValueError("Gateway Helm manifest does not reference the requested image")
    upstream = f"mboxplatform-dispatcher.{namespaces['platform']}.svc.cluster.local:80"
    route = run([
        sys.executable, GATEWAY / "scripts/render-route.py", GATEWAY / "config/routes/agent-business.json",
        GATEWAY / "config/traffic-policy-dev.json", "--upstream", upstream,
    ], capture=True)

    output.mkdir(parents=True, exist_ok=True)
    for filename, objects in [
        ("00-namespaces.yaml", foundation), ("10-platform.yaml", platform), ("20-workers.yaml", worker),
        ("30-monitor.yaml", monitor), ("40-gateway.yaml", gateway),
        ("mbox.yaml", foundation + platform + worker + monitor + gateway),
    ]:
        (output / filename).write_text(dump(objects), encoding="utf-8")
    (output / "gateway-values.yaml").write_text(values_path.read_text(encoding="utf-8"), encoding="utf-8")
    (output / "gateway-route.json").write_text(route, encoding="utf-8")
    return chart, values_path, upstream


def get_or_create_secret(kube, namespace, name, values):
    def existing():
        data = run([*kube, "-n", namespace, "get", "secret", name, "--ignore-not-found", "-o", "json"],
                   capture=True)
        return json.loads(data)["data"] if data.strip() else {}
    data = existing()
    if not data:
        obj = {"apiVersion": "v1", "kind": "Secret", "type": "Opaque",
               "metadata": {"name": name}, "stringData": values}
        try:
            run([*kube, "-n", namespace, "create", "-f", "-"], input_text=dump([obj]), capture=True)
            return values
        except subprocess.CalledProcessError:
            data = existing()
            if not data:
                raise RuntimeError(f"Cannot create Secret {namespace}/{name}") from None
    if any(not data.get(key) for key in values):
        raise ValueError(f"Secret {namespace}/{name} is missing a required key")
    return {key: base64.b64decode(data[key]).decode("utf-8") for key in values}


@contextlib.contextmanager
def admin_tunnel(kube, namespace, timeout):
    command = [*kube, "-n", namespace, "port-forward", "--address", "127.0.0.1",
               "service/mboxgw-admin", ":9180"]
    tunnel = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                              text=True, encoding="utf-8")
    lines = queue.Queue()

    def read_output():
        for line in tunnel.stdout:
            match = re.search(r"Forwarding from 127\.0\.0\.1:(\d+) ->", line)
            if match:
                lines.put(int(match[1]))
                return
        lines.put(None)

    threading.Thread(target=read_output, daemon=True).start()
    try:
        port = lines.get(timeout=timeout)
        if port is None:
            raise RuntimeError("Could not start APISIX Admin port-forward")
        yield f"http://127.0.0.1:{port}"
    except queue.Empty:
        raise RuntimeError("Timed out waiting for APISIX Admin port-forward") from None
    finally:
        if tunnel.poll() is None:
            tunnel.terminate()
        tunnel.wait()
        tunnel.stdout.close()


def install(output, config, chart, values_path, upstream, context, timeout):
    namespaces, _, _, _, _, management, _ = config
    kube = [KUBECTL, "--context", context]
    run([*kube, "cluster-info"], capture=True)
    run([*kube, "apply", "-f", output / "00-namespaces.yaml"])
    # Reuse the cluster's credentials on repeat installation.
    def token():
        return secrets.token_hex(24)

    gateway_ns, platform_ns, monitor_ns = (namespaces[name] for name in ("gateway", "platform", "monitor"))
    admin = get_or_create_secret(kube, gateway_ns, ADMIN_SECRET, {"admin": token(), "viewer": token()})
    get_or_create_secret(kube, gateway_ns, DISPATCH_SECRET, {"token": token()})
    get_or_create_secret(kube, monitor_ns, MONITOR_SECRET, {"viewer": token(), "operator": token()})
    if management:
        lifecycle = get_or_create_secret(kube, platform_ns, LIFECYCLE_SECRET, {"token": token()})
        monitor_lifecycle = get_or_create_secret(kube, monitor_ns, LIFECYCLE_SECRET, lifecycle)
        if monitor_lifecycle["token"] != lifecycle["token"]:
            raise ValueError("The Monitor and Platform lifecycle Secrets have different tokens")
    run([*kube, "apply", "--server-side", "--field-manager=mbox-deploy",
         "-f", output / "10-platform.yaml"])
    for resource in ("workerpools", "agents", "agentrevisions", "agentruntimes"):
        run([*kube, "wait", "--for=condition=Established", f"crd/{resource}.platform.mbox.local",
             f"--timeout={timeout}s"])
    for resource in ("redis", "mboxplatform-controller-manager", "mboxplatform-dispatcher"):
        run([*kube, "-n", platform_ns, "rollout", "status", f"deployment/{resource}",
             f"--timeout={timeout}s"])
    run([*kube, "apply", "-f", output / "20-workers.yaml"])
    run([*kube, "apply", "-f", output / "30-monitor.yaml"])

    script = chart.parent / "helm-post-renderer.sh"
    script.write_text((GATEWAY / "scripts/helm-post-renderer.sh").read_text(encoding="utf-8"),
                      encoding="utf-8", newline="\n")
    shutil.copyfile(GATEWAY / "scripts/helm-post-render.py", script.with_name("helm-post-render.py"))
    script.chmod(0o700)
    run([HELM, "upgrade", "--install", RELEASE, chart, "--kube-context", context,
         "--namespace", gateway_ns, "-f", values_path, "--post-renderer", script,
         "--wait", "--timeout", f"{timeout}s"], env=PYTHON_ENV)
    with admin_tunnel(kube, gateway_ns, timeout) as url:
        route_env = {
            **PYTHON_ENV, "APISIX_ADMIN_URL": url, "APISIX_ADMIN_KEY": admin["admin"],
            "DISPATCHER_UPSTREAM": upstream,
            "TRAFFIC_POLICY_FILE": str(GATEWAY / "config/traffic-policy-dev.json"),
        }
        run(["bash", GATEWAY / "scripts/sync-routes.sh"], env=route_env)
    run([*kube, "-n", monitor_ns, "rollout", "status", "deployment/mboxmonitor", f"--timeout={timeout}s"])
    print(f"Installed development stack in context {context}. See deploy/README.md for acceptance checks.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    default_config = ROOT / "deploy/dev/config/dev.example.yaml"
    default_output = ROOT / "deploy/rendered/dev"
    preview = modes.add_parser("render", help="render without contacting Kubernetes")
    preview.add_argument("config", type=Path, nargs="?", default=default_config)
    preview.add_argument("output", type=Path, nargs="?", default=default_output)
    apply = modes.add_parser("install", help="deploy the development stack")
    apply.add_argument("--config", type=Path, default=default_config)
    apply.add_argument("--output", type=Path, default=default_output)
    apply.add_argument("--context")
    apply.add_argument("--timeout", type=int, default=240)
    options = parser.parse_args()
    try:
        config = load_profile(options.config)
        if options.mode == "install":
            context = options.context or config[-1]
            if not context or options.timeout < 1:
                raise ValueError("Install requires a Kubernetes context and a positive timeout")
        with tempfile.TemporaryDirectory(prefix="mbox-deploy-") as directory:
            workspace = Path(directory)
            generated = workspace / "manifests"
            chart, values, upstream = render(workspace, generated, config)
            destination = options.output.resolve()
            destination.mkdir(parents=True, exist_ok=True)
            for file in generated.iterdir():
                with tempfile.NamedTemporaryFile(dir=destination, prefix=".mbox-", delete=False) as temporary:
                    staging_file = Path(temporary.name)
                    temporary.write(file.read_bytes())
                try:
                    staging_file.replace(destination / file.name)
                finally:
                    staging_file.unlink(missing_ok=True)
            print(f"Rendered configuration: {destination}", flush=True)
            if options.mode == "install":
                install(generated, config, chart, values, upstream, context, options.timeout)
    except (ValueError, OSError, RuntimeError, yaml.YAMLError, subprocess.CalledProcessError) as exc:
        print(f"deploy: {exc}", file=sys.stderr)
        if isinstance(exc, subprocess.CalledProcessError) and exc.stderr:
            print(exc.stderr, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
