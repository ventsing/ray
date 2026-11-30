from concurrent.futures import ThreadPoolExecutor
from threading import Event
from unittest.mock import Mock

import pytest

from ray.experimental.sandbox import SandboxCreationError, SandboxPool
from ray.experimental.sandbox import pool as pool_module


@pytest.fixture
def sandbox_pool(tmp_path, monkeypatch):
    runtime = Mock()
    runtime.create.side_effect = ["first", "second", "third"]
    monkeypatch.setattr(pool_module, "SandboxRuntime", lambda: runtime)
    pressure = tmp_path / "cpu.pressure"
    pool = SandboxPool(
        cpu_budget=1,
        memory_budget="1Gi",
        cpu_pressure_path=str(pressure),
        cpu_overcommit_ratio=2,
        cpu_pressure_threshold=10,
    )
    return pool, pressure, runtime


def test_cpu_overcommit_tracks_pressure(sandbox_pool):
    pool, pressure, runtime = sandbox_pool
    assert pool.create("image", cpu=1, memory="256Mi") == "first"

    with pytest.raises(SandboxCreationError, match="CPU admission"):
        pool.create("image", cpu=1, memory="256Mi")
    pressure.write_text("some avg10=10.00 avg60=0.00 avg300=0.00 total=100\n")
    with pytest.raises(SandboxCreationError, match="CPU admission"):
        pool.create("image", cpu=1, memory="256Mi")

    pressure.write_text("some avg10=1.00 avg60=0.00 avg300=0.00 total=200\n")
    assert pool.create("image", cpu=1, memory="256Mi") == "second"
    assert runtime.create.call_args.kwargs["cpu"] == 1
    assert runtime.create.call_args.kwargs["memory"] == 256 * 1024**2
    with pytest.raises(SandboxCreationError, match="CPU admission"):
        pool.create("image", cpu=0.5, memory="256Mi")

    pressure.write_text("some avg10=20.00 avg60=0.00 avg300=0.00 total=300\n")
    pool.delete("first")
    runtime.delete.assert_called_once_with("first")
    with pytest.raises(SandboxCreationError, match="CPU admission"):
        pool.create("image", cpu=0.5, memory="256Mi")
    pool.delete("second")
    assert pool.create("image", cpu=1, memory="256Mi") == "third"


def test_pending_create_reserves_memory_and_failure_releases_it(sandbox_pool):
    pool, pressure, runtime = sandbox_pool
    pressure.write_text("some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n")
    started = Event()
    finish = Event()

    def fail_create(*args, **kwargs):
        started.set()
        assert finish.wait(timeout=5)
        raise SandboxCreationError("runtime failed")

    runtime.create.side_effect = fail_create
    with ThreadPoolExecutor(max_workers=1) as thread_pool:
        future = thread_pool.submit(pool.create, "image", cpu=1, memory="768Mi")
        try:
            assert started.wait(timeout=5)
            with pytest.raises(SandboxCreationError, match="memory budget"):
                pool.create("image", cpu=1, memory="512Mi")
        finally:
            finish.set()
        with pytest.raises(SandboxCreationError, match="runtime failed"):
            future.result(timeout=5)
    runtime.create.side_effect = ["replacement"]
    assert pool.create("image", cpu=1, memory="1Gi") == "replacement"


def test_failed_delete_keeps_reservation(sandbox_pool):
    pool, _, runtime = sandbox_pool
    sandbox_id = pool.create("image", cpu=1, memory="1Gi")
    runtime.delete.side_effect = RuntimeError("delete failed")
    with pytest.raises(RuntimeError, match="delete failed"):
        pool.delete(sandbox_id)
    with pytest.raises(SandboxCreationError, match="memory budget"):
        pool.create("image", cpu=1, memory="1Gi")
    runtime.delete.side_effect = None
    pool.delete(sandbox_id)
    assert pool.create("image", cpu=1, memory="1Gi") == "second"
