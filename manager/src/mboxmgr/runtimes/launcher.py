"""Render custom Agent Process arguments and environment from Runtime context."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sys
import venv
from dataclasses import dataclass
from pathlib import Path
from typing import Literal
from urllib.parse import quote

from pydantic import BaseModel, ConfigDict, Field, ValidationError

RUNTIME_ENVIRONMENT = {
    "MBOX_AGENT_ID": "agent_id",
    "MBOX_RUNTIME_ID": "runtime_id",
    "MBOX_RUNTIME_PORT": "runtime_port",
    "MBOX_RUNTIME_DIR": "runtime_dir",
    "MBOX_RUNTIME_BASE_PATH": "runtime_base_path",
}
ENVIRONMENT_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
RUNTIME_SPEC_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
RUNTIME_PARAMETER_NAME = re.compile(r"^[A-Za-z][A-Za-z0-9._-]{0,127}$")


class RuntimeParameterSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    environment: str
    required: bool = True
    default: str | None = None
    pattern: str | None = None
    max_length: int = Field(default=4096, ge=1, le=65_536)


class RuntimeSecretSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    file: Path
    required: bool = True
    strip_newline: bool = True


class RuntimeHealthCheck(BaseModel):
    model_config = ConfigDict(extra="forbid")

    path: str = "/internal/healthz"
    initial_delay_seconds: float = Field(default=0, ge=0)
    period_seconds: float = Field(default=0.2, gt=0)
    timeout_seconds: float = Field(default=2, gt=0)
    failure_threshold: int = Field(default=30, ge=1)


class RuntimeIdentityCheck(BaseModel):
    model_config = ConfigDict(extra="forbid")

    paths: list[str] = Field(
        default_factory=lambda: ["/internal/status", "/status"],
        min_length=1,
    )


class RuntimeVenvSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool = False
    path: Path = Path(".venv")
    create_policy: Literal["Never", "IfMissing"] = "IfMissing"
    system_site_packages: bool = False


class RuntimeSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    command: list[str] = Field(min_length=1)
    arguments: list[str] = Field(default_factory=list)
    environment: dict[str, str] = Field(default_factory=dict)
    parameters: dict[str, RuntimeParameterSpec] = Field(default_factory=dict)
    secrets: dict[str, RuntimeSecretSpec] = Field(default_factory=dict)
    health_check: RuntimeHealthCheck | None = None
    identity_check: RuntimeIdentityCheck | None = Field(default_factory=RuntimeIdentityCheck)
    venv: RuntimeVenvSpec = Field(default_factory=RuntimeVenvSpec)
    restart_policy: Literal["Never", "OnFailure", "Always"] = "Never"
    max_restarts: int = Field(default=3, ge=0, le=100)
    restart_backoff_seconds: float = Field(default=1, ge=0, le=300)


class RuntimeSpecRegistryModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    specs: dict[str, RuntimeSpec] = Field(min_length=1)


@dataclass(frozen=True)
class ResolvedRuntimeSpec:
    name: str
    spec: RuntimeSpec
    digest: str
    base_dir: Path


class RuntimeSpecRegistry:
    def __init__(self, specs: dict[str, RuntimeSpec], base_dir: Path) -> None:
        self._specs = specs
        self._base_dir = base_dir

    def resolve(self, name: str) -> ResolvedRuntimeSpec | None:
        spec = self._specs.get(name)
        if spec is None:
            return None
        canonical = json.dumps(
            spec.model_dump(mode="json"),
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")
        return ResolvedRuntimeSpec(
            name,
            spec,
            hashlib.sha256(canonical).hexdigest(),
            self._base_dir,
        )


@dataclass(frozen=True)
class RuntimeLaunchContext:
    agent_id: str
    runtime_id: str
    runtime_port: int
    runtime_dir: Path
    python_executable: str | None = None

    def values(self) -> dict[str, str]:
        return {
            "agent_id": self.agent_id,
            "runtime_id": self.runtime_id,
            "runtime_port": str(self.runtime_port),
            "runtime_dir": str(self.runtime_dir),
            "runtime_base_path": (
                f"/agents/{quote(self.agent_id, safe='')}/"
                f"runtimes/{quote(self.runtime_id, safe='')}/"
            ),
            "python_executable": self.python_executable or sys.executable,
        }


def load_runtime_specs(path: Path) -> RuntimeSpecRegistry:
    resolved_path = path.expanduser().resolve()
    try:
        payload = json.loads(resolved_path.read_text(encoding="utf-8"))
        registry = RuntimeSpecRegistryModel.model_validate(payload)
    except (OSError, json.JSONDecodeError, ValidationError) as exc:
        raise ValueError(f"Invalid Runtime Spec registry: {path}") from exc
    for name, spec in registry.specs.items():
        if not RUNTIME_SPEC_NAME.fullmatch(name):
            raise ValueError(f"Invalid Runtime Spec name: {name}")
        invalid_names = [key for key in spec.environment if not ENVIRONMENT_NAME.fullmatch(key)]
        if invalid_names:
            raise ValueError(f"Invalid Agent environment name: {invalid_names[0]}")
        reserved = set(spec.environment).intersection(RUNTIME_ENVIRONMENT)
        if reserved:
            raise ValueError(f"Runtime Spec cannot override {sorted(reserved)[0]}")
        parameter_environments: set[str] = set()
        for parameter_name, parameter in spec.parameters.items():
            if not RUNTIME_PARAMETER_NAME.fullmatch(parameter_name):
                raise ValueError(f"Invalid Runtime parameter name: {parameter_name}")
            if not ENVIRONMENT_NAME.fullmatch(parameter.environment):
                raise ValueError(f"Invalid Agent environment name: {parameter.environment}")
            if parameter.environment in RUNTIME_ENVIRONMENT:
                raise ValueError(f"Runtime Spec cannot override {parameter.environment}")
            if parameter.environment in spec.environment:
                raise ValueError(
                    f"Runtime parameter environment conflicts with environment: "
                    f"{parameter.environment}"
                )
            if parameter.environment in parameter_environments:
                raise ValueError(f"Runtime parameters share environment: {parameter.environment}")
            if parameter.pattern is not None:
                try:
                    re.compile(parameter.pattern)
                except re.error as exc:
                    raise ValueError(
                        f"Invalid Runtime parameter pattern: {parameter_name}"
                    ) from exc
            parameter_environments.add(parameter.environment)
        secret_environments = set(spec.secrets)
        for environment_name in secret_environments:
            if not ENVIRONMENT_NAME.fullmatch(environment_name):
                raise ValueError(f"Invalid Agent environment name: {environment_name}")
            if environment_name in RUNTIME_ENVIRONMENT:
                raise ValueError(f"Runtime Spec cannot override {environment_name}")
        conflicts = secret_environments.intersection(set(spec.environment) | parameter_environments)
        if conflicts:
            raise ValueError(
                f"Runtime Secret environment conflicts with another value: {sorted(conflicts)[0]}"
            )
        check_paths = []
        if spec.health_check is not None:
            check_paths.append(spec.health_check.path)
        if spec.identity_check is not None:
            check_paths.extend(spec.identity_check.paths)
        invalid_path = next(
            (check_path for check_path in check_paths if not check_path.startswith("/")),
            None,
        )
        if invalid_path is not None:
            raise ValueError(f"Runtime HTTP check path must start with /: {invalid_path}")
        if spec.venv.enabled and (spec.venv.path.is_absolute() or ".." in spec.venv.path.parts):
            raise ValueError("Runtime venv path must stay inside Runtime Home")
        if any(not part for part in spec.command):
            raise ValueError("Runtime Spec command cannot be empty")
    return RuntimeSpecRegistry(registry.specs, resolved_path.parent)


def resolve_runtime_parameters(
    spec: RuntimeSpec,
    supplied: dict[str, str] | None,
) -> dict[str, str]:
    values = supplied or {}
    unknown = sorted(set(values).difference(spec.parameters))
    if unknown:
        raise ValueError(f"Unknown Runtime parameter: {unknown[0]}")
    resolved: dict[str, str] = {}
    for name, parameter in spec.parameters.items():
        value = values.get(name, parameter.default)
        if value is None:
            if parameter.required:
                raise ValueError(f"Missing Runtime parameter: {name}")
            continue
        if len(value) > parameter.max_length:
            raise ValueError(f"Runtime parameter is too long: {name}")
        if parameter.pattern is not None and re.fullmatch(parameter.pattern, value) is None:
            raise ValueError(f"Invalid Runtime parameter: {name}")
        resolved[name] = value
    return resolved


def runtime_config_digest(spec_digest: str, parameters: dict[str, str]) -> str:
    canonical = json.dumps(
        {"runtime_spec_hash": spec_digest, "parameters": parameters},
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def prepare_runtime_venv(
    spec: RuntimeSpec,
    runtime_dir: Path,
) -> tuple[str, dict[str, str]]:
    if not spec.venv.enabled:
        return sys.executable, {}
    venv_dir = (runtime_dir / spec.venv.path).resolve()
    scripts_dir = venv_dir / ("Scripts" if os.name == "nt" else "bin")
    python_executable = scripts_dir / ("python.exe" if os.name == "nt" else "python")
    if not python_executable.is_file():
        if spec.venv.create_policy == "Never":
            raise ValueError("Runtime venv does not exist and create_policy is Never")
        try:
            venv.EnvBuilder(
                with_pip=False,
                system_site_packages=spec.venv.system_site_packages,
            ).create(venv_dir)
        except OSError as exc:
            raise ValueError("Runtime venv could not be created") from exc
    inherited_path = os.environ.get("PATH", "")
    return str(python_executable), {
        "VIRTUAL_ENV": str(venv_dir),
        "PATH": (
            f"{scripts_dir}{os.pathsep}{inherited_path}" if inherited_path else str(scripts_dir)
        ),
    }


def render_runtime_spec(
    resolved_spec: ResolvedRuntimeSpec,
    context: RuntimeLaunchContext,
    parameters: dict[str, str] | None = None,
) -> tuple[tuple[str, ...], dict[str, str]]:
    spec = resolved_spec.spec
    runtime_parameters = resolve_runtime_parameters(spec, parameters)
    values = context.values()
    try:
        command = tuple(part.format_map(values) for part in spec.command)
        arguments = tuple(argument.format_map(values) for argument in spec.arguments)
        environment = {name: value.format_map(values) for name, value in spec.environment.items()}
    except KeyError as exc:
        raise ValueError(f"Unknown Runtime Spec placeholder: {exc.args[0]}") from exc
    for name, value in runtime_parameters.items():
        environment[spec.parameters[name].environment] = value
    for environment_name, secret in spec.secrets.items():
        secret_path = secret.file.expanduser()
        if not secret_path.is_absolute():
            secret_path = resolved_spec.base_dir / secret_path
        try:
            value = secret_path.read_text(encoding="utf-8")
        except OSError as exc:
            if not secret.required and isinstance(exc, FileNotFoundError):
                continue
            raise ValueError(f"Runtime Secret could not be read: {environment_name}") from exc
        if secret.strip_newline:
            value = value.rstrip("\r\n")
        environment[environment_name] = value
    return command + arguments, environment
