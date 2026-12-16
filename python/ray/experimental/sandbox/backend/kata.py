"""A Kubernetes Pod per Ray sandbox, using the Kata RuntimeClass."""

import json
import logging
import math
import re
import subprocess
import time
from uuid import uuid4

from ray.experimental.sandbox.backend.base import BaseSandboxBackend, ExecResult, SandboxStatus
from ray.experimental.sandbox.config import SandboxConfig, parse_memory_bytes
from ray.experimental.sandbox.exceptions import (
    SandboxCreationError,
    SandboxError,
    SandboxExecError,
    SandboxNotFoundError,
    SandboxTimeoutError,
)

logger = logging.getLogger(__name__)
_POD = re.compile(r"ray-kata-[a-f0-9]{32}")
_CONTAINER = "sandbox"
_MIB = 1024**2


class KataSandboxBackend(BaseSandboxBackend):
    """Manage Kata Pods through kubectl in a configured Kubernetes namespace."""

    def __init__(self, namespace="default", image_manager=None, *, runtime_class="kata"):
        if not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", namespace):
            raise ValueError("kubernetes_namespace must be a Kubernetes namespace name")
        if (
            not re.fullmatch(r"kata(?:-[a-z0-9]+(?:[.-][a-z0-9]+)*)?", runtime_class)
            or len(runtime_class) > 253
        ):
            raise ValueError('kubernetes_runtime_class must be "kata" or a "kata-*" name')
        super().__init__(image_manager=image_manager)
        self._runtime_class = runtime_class
        self._command = ["kubectl", "--namespace", namespace]
        self._sandboxes = {}
        self._owner = uuid4().hex

    @staticmethod
    def check_resources(cpu, memory):
        millicores = cpu * 1000
        if not math.isfinite(millicores) or cpu <= 0 or not math.isclose(
            millicores, round(millicores), rel_tol=0, abs_tol=1e-8
        ):
            raise SandboxCreationError("Kata CPU must be positive with millicore precision")
        size = parse_memory_bytes(memory) or 0
        if not 256 * _MIB <= size <= 64 * 1024 * _MIB:
            raise SandboxCreationError("Kata memory must be between 256Mi and 64Gi")

    def _kubectl(self, args, *, timeout=30, data=None, stderr=subprocess.PIPE):
        try:
            return subprocess.run(
                [*self._command, *args], input=data, stdout=subprocess.PIPE,
                stderr=stderr, timeout=timeout, check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise SandboxTimeoutError(f"Kubernetes operation timed out: {args[0]}") from exc
        except OSError as exc:
            raise SandboxError(f"Unable to run kubectl: {exc}") from exc

    @staticmethod
    def _checked(result):
        if result.returncode:
            raise SandboxError(result.stderr.decode(errors="replace").strip())
        return result.stdout

    def create_sandbox(self, config: SandboxConfig) -> str:
        self.check_resources(config.cpu, config.memory)
        if config.network != "public" or config.cidr_allowlist is not None:
            raise SandboxCreationError(
                "Kata requires explicit network='public'; access is controlled by Kubernetes"
            )
        if (config.mounts or config.gpu_ids or config.dns or config.capabilities is not None
                or parse_memory_bytes(config.disk) or config.oom_score_adj is not None
                or config._oci_spec_transform_fn is not None or config._ignore_cgroups
                or not config.rootless):
            raise SandboxCreationError("The requested sandbox options are unsupported by Kata")
        if not math.isfinite(config.timeout_seconds) or config.timeout_seconds <= 0:
            raise SandboxCreationError("Kata creation timeout must be finite and positive")
        sandbox_id = f"ray-kata-{uuid4().hex}"
        limits = {
            "cpu": f"{round(config.cpu * 1000)}m",
            "memory": str(parse_memory_bytes(config.memory)),
        }
        container = {
            "name": _CONTAINER,
            "image": config.image,
            "command": ["/bin/sh", "-c", "exec sleep 2147483647"],
            "env": [{"name": key, "value": value} for key, value in config.env.items()],
            "resources": {"requests": limits, "limits": limits},
            "securityContext": {"allowPrivilegeEscalation": False},
        }
        if config.workdir:
            container["workingDir"] = config.workdir
        spec = {
            "runtimeClassName": self._runtime_class,
            "restartPolicy": "Never",
            "automountServiceAccountToken": False,
            "enableServiceLinks": False,
            "containers": [container],
        }
        manifest = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": sandbox_id,
                "labels": {
                    "app.kubernetes.io/managed-by": "ray-kata",
                    "ray.io/sandbox-owner": self._owner,
                },
            },
            "spec": spec,
        }
        deadline = time.monotonic() + config.timeout_seconds
        created = False
        try:
            self._checked(self._kubectl(
                ["create", "-f", "-"], data=json.dumps(manifest).encode(),
                timeout=config.timeout_seconds,
            ))
            created = True
            remaining = deadline - time.monotonic()
            logger.debug("Kata Pod %s submitted in %.1f ms", sandbox_id,
                         (config.timeout_seconds - remaining) * 1000)
            if remaining <= 0:
                raise SandboxTimeoutError("Kata creation timed out before readiness")
            self._checked(self._kubectl(
                ["wait", "--for=condition=Ready", f"pod/{sandbox_id}",
                 f"--timeout={max(1, math.ceil(remaining))}s"],
                timeout=remaining,
            ))
        except BaseException as exc:
            detail = None
            if created and isinstance(exc, SandboxError):
                detail = self._pending_reason(sandbox_id)
            try:
                self._delete_pod(sandbox_id)
            except SandboxError as cleanup_error:
                logger.warning("Failed to clean up Kata Pod %s: %s", sandbox_id, cleanup_error)
            if not isinstance(exc, SandboxError):
                raise
            message = f"Kata Pod {sandbox_id} failed: {exc}"
            if detail:
                message += f" ({detail})"
            raise SandboxCreationError(message) from exc
        logger.debug("Kata Pod %s ready in %.1f ms", sandbox_id,
                     (time.monotonic() - deadline + config.timeout_seconds) * 1000)
        self._sandboxes[sandbox_id] = config
        return sandbox_id

    def _pending_reason(self, sandbox_id):
        try:
            data = self._checked(self._kubectl(
                ["get", "pod", sandbox_id, "--ignore-not-found", "-o", "json"],
                timeout=3,
            ))
            status = json.loads(data).get("status", {}) if data else {}
        except (SandboxError, ValueError):
            return None
        for condition in status.get("conditions", []):
            if condition.get("type") == "PodScheduled" and condition.get("status") == "False":
                return condition.get("message") or condition.get("reason")
        for container in status.get("containerStatuses", []):
            waiting = container.get("state", {}).get("waiting", {})
            if waiting:
                return waiting.get("message") or waiting.get("reason")
        return None

    def _delete_pod(self, sandbox_id):
        self._checked(self._kubectl([
            "delete", "pods", "--field-selector", f"metadata.name={sandbox_id}",
            "--selector", f"ray.io/sandbox-owner={self._owner}",
            "--ignore-not-found", "--wait=true", "--timeout=25s",
        ]))

    def delete_sandbox(self, sandbox_id):
        if sandbox_id in self._sandboxes:
            self._delete_pod(sandbox_id)
            self._sandboxes.pop(sandbox_id, None)

    def get_config(self, sandbox_id: str) -> SandboxConfig:
        if not isinstance(sandbox_id, str) or not _POD.fullmatch(sandbox_id):
            raise SandboxNotFoundError(sandbox_id)
        try:
            return self._sandboxes[sandbox_id]
        except KeyError:
            raise SandboxNotFoundError(sandbox_id) from None

    def _pod(self, sandbox_id, *, timeout=30):
        self.get_config(sandbox_id)
        data = self._checked(self._kubectl([
            "get", "pod", sandbox_id, "--ignore-not-found", "-o", "json"
        ], timeout=timeout))
        return json.loads(data) if data else {}

    def get_status(self, sandbox_id, *, timeout=30):
        try:
            pod = self._pod(sandbox_id, timeout=timeout)
        except SandboxNotFoundError:
            return SandboxStatus.TERMINATED
        if not pod or pod.get("metadata", {}).get("deletionTimestamp"):
            return SandboxStatus.TERMINATED
        status = pod.get("status", {})
        phase = status.get("phase")
        if phase == "Running" and any(
            c.get("type") == "Ready" and c.get("status") == "True"
            for c in status.get("conditions", [])
        ):
            return SandboxStatus.RUNNING
        return {"Failed": SandboxStatus.ERROR, "Succeeded": SandboxStatus.TERMINATED}.get(
            phase, SandboxStatus.PENDING
        )

    def get_termination_reason(self, sandbox_id):
        try:
            status = self._pod(sandbox_id).get("status", {})
        except SandboxNotFoundError:
            return None
        for container in status.get("containerStatuses", []):
            terminated = container.get("state", {}).get("terminated", {})
            if container.get("name") == _CONTAINER and terminated.get("exitCode", 0):
                return terminated.get("reason")
        return status.get("reason") if status.get("phase") == "Failed" else None

    def _exec(self, sandbox_id, args, *, timeout=30, data=None, combine_output=False):
        self.get_config(sandbox_id)
        command = ["exec", sandbox_id, "-c", _CONTAINER]
        if data is not None:
            command.append("-i")
        return self._kubectl(
            [*command, "--", *args], timeout=timeout, data=data,
            stderr=subprocess.STDOUT if combine_output else subprocess.PIPE,
        )

    def exec_command(
        self, sandbox_id, command, timeout=None, cwd=None, env=None, shell=None,
        user=None, combine_output=False,
    ):
        config = self.get_config(sandbox_id)
        if user is not None:
            raise SandboxError("Kata exec uses the image user")
        args = (
            [shell or config.shell, "-c", command]
            if isinstance(command, str)
            else list(command)
        )
        if not args:
            raise ValueError("command must not be empty")
        if env:
            if any(not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key) for key in env):
                raise ValueError("Invalid environment variable name")
            args = ["env", *(f"{key}={value}" for key, value in env.items()), *args]
        if cwd is not None:
            args = ["/bin/sh", "-c", 'cd -- "$1" && shift && exec "$@"', "ray-kata", cwd, *args]
        if timeout is not None:
            if not math.isfinite(timeout) or timeout <= 0:
                raise ValueError("timeout must be finite and positive")
            args = ["timeout", "-k", "1", str(timeout), *args]
        started = time.monotonic()
        result = self._exec(sandbox_id, args, timeout=None if timeout is None else timeout + 5,
                            combine_output=combine_output)
        duration = time.monotonic() - started
        # kubectl prints this trailer when the remote command itself exits nonzero.
        trailer = rb"command terminated with exit code \d+\r?\n?\Z"
        output = result.stdout if combine_output else result.stderr
        if result.returncode and not re.search(trailer, output):
            raise SandboxExecError(output.decode(errors="replace").strip())
        if timeout is not None and result.returncode == 124:
            raise SandboxTimeoutError("Kata command timed out")
        if combine_output:
            return ExecResult(result.returncode, "", "", duration, re.sub(trailer, b"", output))
        stderr = re.sub(trailer, b"", result.stderr)
        return ExecResult(result.returncode, result.stdout.decode(errors="replace"),
                          stderr.decode(errors="replace"), duration)

    def read_file(self, sandbox_id, path):
        return self._checked(self._exec(sandbox_id, [
            "/bin/sh", "-c", 'cat < "$1"', "ray-kata", path,
        ]))

    def write_file(self, sandbox_id, path, content, append=False):
        command = 'cat >> "$1"' if append else 'cat > "$1"'
        data = content.encode() if isinstance(content, str) else content
        args = ["/bin/sh", "-c", command, "ray-kata", path]
        self._checked(self._exec(sandbox_id, args, data=data))

    def checkpoint_sandbox(self, *args, **kwargs):
        raise NotImplementedError("Kata does not support runsc checkpoints")

    def restore_sandbox(self, *args, **kwargs):
        raise NotImplementedError("Kata does not support restoring runsc checkpoints")

    def pause_sandbox(self, *args, **kwargs):
        raise NotImplementedError("Kubernetes does not expose Kata Pod pause")

    def resume_sandbox(self, *args, **kwargs):
        raise NotImplementedError("Kubernetes does not expose Kata Pod resume")
