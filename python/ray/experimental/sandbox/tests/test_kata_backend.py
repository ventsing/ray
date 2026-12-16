import json
import subprocess
from unittest.mock import Mock

import pytest

from ray.experimental import sandbox
from ray.experimental.sandbox import SandboxCreationError, SandboxPool, SandboxRuntime
from ray.experimental.sandbox.backend.base import SandboxStatus
from ray.experimental.sandbox.backend.kata import KataSandboxBackend
from ray.experimental.sandbox.config import SandboxConfig
from ray.experimental.sandbox.exceptions import SandboxExecError


def result(code=0, stdout=b"", stderr=b""):
    return subprocess.CompletedProcess([], code, stdout, stderr)


@pytest.fixture
def kube(monkeypatch):
    run = Mock(return_value=result())
    monkeypatch.setattr(subprocess, "run", run)
    return run


def test_kata_runtime_uses_separate_pod_and_preserves_file_bytes(kube):
    runtime = SandboxRuntime(backend="kata", kubernetes_namespace="workloads")
    sid = runtime.create("busybox:1.37", cpu=1, memory="256Mi", network="public")
    create, wait = kube.call_args_list
    assert create.args[0][:3] == ["kubectl", "--namespace", "workloads"]
    assert runtime.backend.get_config(sid).image == "busybox:1.37"
    manifest = json.loads(create.kwargs["input"])
    assert manifest["metadata"]["name"] == sid
    assert manifest["spec"]["runtimeClassName"] == "kata"
    assert not manifest["spec"]["automountServiceAccountToken"]
    resources = manifest["spec"]["containers"][0]["resources"]
    assert resources["requests"] == resources["limits"] == {
        "cpu": "1000m", "memory": "268435456"
    }
    assert f"pod/{sid}" in wait.args[0]
    data = b"\x00\xff"
    runtime.write_file(sid, "/tmp/a b", data)
    assert kube.call_args.kwargs["input"] == data
    assert "-i" in kube.call_args.args[0]
    kube.return_value = result(stdout=data)
    assert runtime.read_file(sid, "/tmp/a b") == data
    runtime.delete(sid)
    assert f"metadata.name={sid}" in kube.call_args.args[0]
    owner = manifest["metadata"]["labels"]["ray.io/sandbox-owner"]
    assert f"ray.io/sandbox-owner={owner}" in kube.call_args.args[0]
    calls = kube.call_count
    runtime.delete(sid)
    assert kube.call_count == calls


def test_failed_kata_readiness_rolls_back_pod(kube):
    backend = KataSandboxBackend()
    pending = {
        "status": {"conditions": [
            {"type": "PodScheduled", "status": "False", "message": "no Kata nodes"}
        ]}
    }
    kube.side_effect = [
        result(), result(1, stderr=b"pod did not become ready"),
        result(stdout=json.dumps(pending).encode()), result(),
    ]
    with pytest.raises(SandboxCreationError, match="pod did not become ready.*no Kata nodes"):
        backend.create_sandbox(SandboxConfig("busybox", cpu=1, memory="256Mi", network="public"))
    assert kube.call_args.args[0][3:5] == ["delete", "pods"]
    assert not backend._sandboxes


def test_kata_rejects_offline_and_unsupported_memory_before_api(kube):
    backend = KataSandboxBackend()
    with pytest.raises(SandboxCreationError, match="network='public'"):
        backend.create_sandbox(SandboxConfig("busybox", cpu=1, memory="256Mi"))
    with pytest.raises(SandboxCreationError, match="256Mi"):
        backend.create_sandbox(SandboxConfig("busybox", cpu=1, memory="128Mi", network="public"))
    kube.assert_not_called()


def test_kata_exec_separates_command_failure_and_api_error(kube):
    backend = KataSandboxBackend()
    sid = backend.create_sandbox(SandboxConfig("busybox", cpu=1, memory="256Mi", network="public"))
    kube.return_value = result(7, stderr=b"app error\ncommand terminated with exit code 7\n")
    execution = backend.exec_command(sid, ["example", ";data"], cwd="/a b", env={"K": "v v"})
    assert execution.exit_code == 7
    assert execution.stderr == "app error\n"
    assert kube.call_args.args[0][-6:] == ["ray-kata", "/a b", "env", "K=v v", "example", ";data"]
    kube.return_value = result(1, stderr=b"Error from server (Forbidden)")
    with pytest.raises(SandboxExecError, match="Forbidden"):
        backend.exec_command(sid, ["true"])


def test_kata_pool_enforces_fixed_budget_even_when_host_psi_is_low(kube, tmp_path):
    pressure = tmp_path / "cpu.pressure"
    pressure.write_text("some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n")
    pool = SandboxPool(
        cpu_budget=1, memory_budget="1Gi", cpu_pressure_path=str(pressure), backend="kata"
    )
    sid = pool.create("busybox", cpu=1, memory="256Mi", network="public")
    with pytest.raises(SandboxCreationError, match="CPU admission"):
        pool.create("busybox", cpu=1, memory="256Mi", network="public")
    kube.return_value = result(
        stdout=b'{"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}}'
    )
    assert pool._runtime.get_status(sid) is SandboxStatus.RUNNING
    kube.return_value = result()
    pool.delete(sid)
    assert pool.create("busybox", cpu=1, memory="256Mi", network="public") != sid


def test_kata_actor_uses_kubernetes_for_workload_resources(monkeypatch):
    actor = Mock()
    monkeypatch.setattr(sandbox, "Sandbox", actor)
    sandbox.create(
        "busybox", backend="kata", kubernetes_namespace="jobs",
        kubernetes_runtime_class="kata-fc",
        cpu=2, memory="1Gi", network="public",
    )
    actor.options.assert_called_once_with(num_cpus=0)
    kwargs = actor.options.return_value.remote.call_args.kwargs
    assert kwargs["backend"] == "kata"
    assert kwargs["kubernetes_namespace"] == "jobs"
    assert kwargs["kubernetes_runtime_class"] == "kata-fc"
    assert kwargs["cpu"] == 2
    assert kwargs["memory"] == "1Gi"


def test_prewarmed_kata_pod_is_claimed_once_and_counts_against_budget(kube, tmp_path):
    pool = SandboxPool(
        cpu_budget=1, memory_budget="1Gi", cpu_pressure_path=str(tmp_path / "cpu.pressure"),
        backend="kata", kubernetes_runtime_class="kata-fc",
    )
    spec = {"cpu": 1, "memory": "256Mi", "network": "public"}
    pool.prewarm("busybox", **spec)
    manifest = json.loads(kube.call_args_list[0].kwargs["input"])
    assert manifest["spec"]["runtimeClassName"] == "kata-fc"
    prewarmed = manifest["metadata"]["name"]
    with pytest.raises(SandboxCreationError, match="CPU admission"):
        pool.create("another-image", **spec)
    kube.return_value = result(stdout=json.dumps({
        "status": {"phase": "Running", "conditions": [{"type": "Ready", "status": "True"}]}
    }).encode())
    assert pool.create("busybox", **dict(spec, memory=256 * 1024**2)) == prewarmed
    assert [c.args[0][3] for c in kube.call_args_list] == ["create", "wait", "get"]
    with pytest.raises(SandboxCreationError, match="CPU admission"):
        pool.create("busybox", **spec)
    kube.return_value = result()
    pool.delete(prewarmed)
    assert pool.create("busybox", **spec) != prewarmed


def test_stale_prewarmed_kata_pod_is_replaced_and_idle_pool_can_be_drained(kube, tmp_path):
    pool = SandboxPool(
        cpu_budget=2, memory_budget="1Gi", cpu_pressure_path=str(tmp_path / "cpu.pressure"),
        backend="kata",
    )
    spec = {"cpu": 1, "memory": "256Mi", "network": "public"}
    pool.prewarm("busybox", **spec)
    pool.prewarm("other-image", **spec)
    stale = json.loads(kube.call_args_list[0].kwargs["input"])["metadata"]["name"]
    kube.reset_mock()
    kube.side_effect = [result(), result(), result(), result(), result(), result()]
    assert pool.create("busybox", **spec) != stale
    assert [c.args[0][3] for c in kube.call_args_list] == ["get", "delete", "create", "wait"]
    assert pool.drain_warm() == 1
    assert pool.drain_warm() == 0


def test_kata_rejects_non_kata_runtime_class(kube):
    with pytest.raises(ValueError, match="kubernetes_runtime_class"):
        SandboxRuntime(backend="kata", kubernetes_runtime_class="runc")
    kube.assert_not_called()
