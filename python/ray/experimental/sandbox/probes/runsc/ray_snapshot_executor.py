"""Ray executor for one node-local snapshot and its elastic restore pool."""

from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field, replace
import math
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Condition, Event, Lock, Thread
import time

import ray

from probe_swe_elastic import ElasticPool, TICK
from probe_swe_checkpoint import LeaseWorkspace, RestoreController
from probe_swe_staged import (
    CheckpointFixture, GuestBridge, MIB, Prepared, SnapshotRuntime, build_template, cgroup_slots, cpu_seconds,
    pin_current_process,
)


@dataclass
class Lease:
    prepared: Prepared
    lock: Lock = field(default_factory=Lock)
    deleting: bool = False


@ray.remote(num_cpus=1, concurrency_groups={"acquire": 32, "lease": 16, "control": 1})
class RaySnapshotExecutor:
    def __init__(
        self, run_id, image, cache, launcher_bytes, slots, minimum, producers, memory_budget,
        fixed, bridge_lifetime="handoff", app=None, rootfs_digest=None, restore_diagnostic=None,
        restore_wait="poll", state_engine=None, readiness=None, precreate_sentry=False, restore_controller=False,
        control_cpus=(), sandbox_cpus=(), cache_bundle_spec=False, fixed_task_limits=None,
        inside_sandbox_delegate=False, profile_phase_cpu=False, workspace_root=None,
    ):
        if not run_id or len(run_id) != 12 or any(c not in "0123456789abcdef" for c in run_id):
            raise ValueError("run ID must contain 12 lowercase hexadecimal characters")
        if (slots < 1 or not 0 <= minimum <= slots or producers < 1
                or memory_budget < 1 or (fixed and not minimum)):
            raise ValueError("invalid restore-pool sizing")
        if bridge_lifetime not in ("handoff", "lease"):
            raise ValueError("invalid bridge lifetime")
        self.retire_bridge = bridge_lifetime == "handoff"
        self.on_demand = minimum == 0
        self.precreate_sentry = precreate_sentry
        if (precreate_sentry and (not self.on_demand or readiness != "stdio")
                or restore_controller and not precreate_sentry):
            raise ValueError("staged restore requires a zero-inventory stdio executor")
        if fixed_task_limits is not None and not self.on_demand:
            raise ValueError("preconfigured task limits require an on-demand executor")
        self.fixed_task_limits = fixed_task_limits
        self.control_cpus = tuple(control_cpus)
        self.node_id = ray.get_runtime_context().get_node_id()
        self.address = ray.util.get_node_ip_address()
        self.host = os.environ["HOSTNAME"]
        self.state = Condition()
        self.leases = {}
        self.bridges_to_reap = []
        self.active = 0
        self.closing = False
        self.resources = ExitStack()
        self.stop = Event()
        pod = Path("/hostcg/kubepods/burstable") / ("pod" + os.environ["POD_UID"])
        self.pod_cgroup = pod
        parent = pod / "ray-sandbox" if inside_sandbox_delegate else pod
        if not {"cpu", "memory"} <= set((parent / "cgroup.subtree_control").read_text().split()):
            raise RuntimeError(f"benchmark parent has no CPU or memory delegation: {parent}")
        self.root = parent / f"bench-ray-swe-{run_id}"
        with ExitStack() as startup:
            self.workspaces = None if workspace_root is None else LeaseWorkspace(workspace_root)
            if self.workspaces is not None:
                startup.callback(self.workspaces.close)
            directory = startup.enter_context(TemporaryDirectory(prefix="swe-ray-"))
            launcher = Path(directory) / "clone_into_cgroup"
            launcher.write_bytes(launcher_bytes)
            launcher.chmod(0o700)
            fixture_args = {
                "image": image, "image_cache": cache, "state_engine": state_engine,
                "readiness": readiness, "cache_bundle_spec": cache_bundle_spec,
            }
            if app is not None:
                fixture_args["app"] = app
            fixture = CheckpointFixture(Path(directory), **fixture_args)
            self.fixture = fixture
            expected = build_template(fixture, rootfs_digest=rootfs_digest)
            if self.control_cpus:
                pin_current_process(self.control_cpus)
            self.runtime = SnapshotRuntime(
                fixture, expected, bridge=True, launcher=str(launcher), retire_bridge=self.retire_bridge,
                diagnostic=restore_diagnostic, wait_via_pidfd=restore_wait == "pidfd",
                prebound=fixed_task_limits is not None, profile_phase_cpu=profile_phase_cpu,
            )
            groups = startup.enter_context(cgroup_slots(self.root, slots, sandbox_cpus, fixed_task_limits))
            controller = startup.enter_context(RestoreController(fixture)) if restore_controller else None
            self.pool = ElasticPool(
                self.runtime, groups, minimum=minimum, producers=producers,
                memory_budget=memory_budget, fixed=fixed, controller=controller,
            )
            startup.enter_context(self.pool.workers())
            self.pool.wait_ready()
            governor = Thread(target=self._govern, name="snapshot-pool-governor", daemon=True)
            governor.start()
            startup.callback(governor.join)
            startup.callback(self.stop.set)
            self.resources = startup.pop_all()

    def _govern(self):
        try:
            while not self.stop.wait(TICK):
                self.pool.reconcile()
                with self.state:
                    self.bridges_to_reap = [
                        process for process in self.bridges_to_reap if process.poll() is None
                    ]
        except Exception as error:
            with self.pool.condition:
                self.pool.failure = error
                self.pool.condition.notify_all()

    @contextmanager
    def _operation(self):
        with self.state:
            if self.closing:
                raise RuntimeError("snapshot executor is closing")
            self.active += 1
        try:
            yield
        finally:
            with self.state:
                self.active -= 1
                self.state.notify_all()

    @ray.method(concurrency_group="control")
    def stats(self):
        with self.pool.condition, self.state:
            self.pool.check()
            affinity = sorted(os.sched_getaffinity(0))
            if self.control_cpus and affinity != list(self.control_cpus):
                raise RuntimeError(f"Ray control worker affinity changed: {affinity}")
            return {
                "node_id": self.node_id, "address": self.address, "host": self.host,
                "control_affinity": affinity,
                "target": self.pool.target, "idle": len(self.pool.idle), "leases": len(self.leases),
                "restoring": self.pool.restoring, "retiring": self.pool.retiring + len(self.pool.recycle_pending),
                "restored": self.pool.finished, "evicted": self.pool.evicted,
                "staged": len(self.pool.staged), "staged_restored": self.pool.staged_restored,
                "bridge_reaps": len(self.bridges_to_reap),
                "subtree_cpu_seconds": cpu_seconds(self.root),
                "phase_totals": self.runtime.phase_stats(),
                "pod_cpu_seconds": cpu_seconds(self.pod_cgroup),
                "benchmark_parent_cpu_max": (self.root.parent / "cpu.max").read_text().strip(),
                "benchmark_parent": str(self.root.parent),
                "memory_mib": round(int((self.root / "memory.current").read_text()) / MIB, 2),
                "cgroup_empty_slots": len(self.pool.free),
            }

    @ray.method(concurrency_group="control")
    def density_stats(self):
        stats = self.stats()
        with self.state:
            bridges = [lease.prepared.bridge for lease in self.leases.values()]
        alive = 0
        pss_kib = 0
        for bridge in bridges:
            if not isinstance(bridge, GuestBridge):
                continue
            process = bridge.process
            if process.poll() is not None:
                continue
            try:
                lines = Path(f"/proc/{process.pid}/smaps_rollup").read_text().splitlines()
            except (FileNotFoundError, ProcessLookupError):
                continue
            pss_kib += next(int(line.split()[1]) for line in lines if line.startswith("Pss:"))
            alive += 1
        return {**stats, "lease_bridges": alive, "lease_bridge_pss_mib": round(pss_kib / 1024, 2)}

    @ray.method(concurrency_group="control")
    def reserve(self, count, ttl_seconds):
        if (
            not isinstance(count, int) or not 0 <= count <= self.pool.capacity
            or not math.isfinite(ttl_seconds) or ttl_seconds <= 0
        ):
            raise ValueError("invalid reservation")
        with self._operation():
            self.pool.reserve(count, time.monotonic() + ttl_seconds)

    @ray.method(concurrency_group="control")
    def prepare_restore(self, count=1):
        with self._operation():
            if not self.precreate_sentry:
                raise RuntimeError("this executor has no staging phase")
            self.pool.stage(count)

    @ray.method(concurrency_group="acquire")
    def create(self, request_number, cpu, memory, workspace=None):
        """Acquire a lease, optionally mounting a node-local directory at /workspace."""
        if workspace is not None and self.workspaces is None:
            raise ValueError("this executor has no workspace root configured")
        start = time.monotonic()
        if not math.isfinite(cpu) or not 0.01 <= cpu <= 8:
            raise ValueError("CPU must be within the executor's supported range")
        if not isinstance(memory, int) or memory <= 0 or memory % os.sysconf("SC_PAGE_SIZE"):
            raise ValueError("memory must be a positive page-aligned byte count")
        if self.fixed_task_limits is not None and (cpu, memory) != self.fixed_task_limits:
            raise ValueError("request limits differ from the executor's preconfigured task limits")
        with self._operation():
            # A zero-inventory pool restores for actual waiters without forecasting.
            if not self.on_demand:
                self.pool.offer()
            prepared, hit = self.pool.acquire()
            acquired = time.monotonic()
            try:
                if workspace is not None:
                    gofer = self.workspaces.mount(self.fixture, prepared, workspace)
                    prepared = replace(prepared, workspace_gofer=gofer)
                bound = self.runtime.handoff(prepared, request_number, cpu=cpu, memory=memory)
                with self.state:
                    self.leases[prepared.sandbox_id] = Lease(prepared)
                    if self.retire_bridge and isinstance(prepared.bridge, GuestBridge):
                        self.bridges_to_reap.append(prepared.bridge.process)
            except BaseException:
                self.pool.release(prepared)
                raise
        finished = time.monotonic()
        result = {
            "sandbox_id": prepared.sandbox_id, "node_id": self.node_id,
            "hit": hit, "actor_seconds": finished - start,
            "pool_wait_seconds": acquired - start, "bind_seconds": bound - acquired,
        }
        if self.on_demand and not hit and prepared.restore_started_at >= start:
            result["cold_phases"] = {
                "dispatch_restore": prepared.restore_started_at - start,
                "prepare_bundle": prepared.bundle_seconds,
                "launch_and_restore": prepared.launch_seconds - prepared.bundle_seconds,
                "verify_placement": prepared.placement_seconds,
                "spawn_guest_bridge": prepared.bridge_start_seconds,
                "wait_guest_refill": (
                    prepared.restore_seconds - prepared.launch_seconds
                    - prepared.placement_seconds - prepared.bridge_start_seconds
                ),
                "publish_and_acquire": acquired - prepared.guest_ready_at,
                "bind_task_limits": bound - acquired,
                "guest_task_handoff": finished - bound,
            }
        if prepared.diagnostics is not None:
            result["cold_detail"] = prepared.diagnostics
        return result

    @ray.method(concurrency_group="lease")
    def exec_cmd(self, sandbox_id, argv):
        with self._operation():
            with self.state:
                lease = self.leases[sandbox_id]
            with lease.lock:
                if lease.deleting:
                    raise RuntimeError("snapshot lease is being deleted")
                result = self.fixture.run("exec", sandbox_id, *argv, check=False)
                return result.returncode, result.stdout, result.stderr

    @ray.method(concurrency_group="lease")
    def delete(self, sandbox_id):
        with self._operation():
            with self.state:
                lease = self.leases.get(sandbox_id)
            if lease is None:
                return False
            with lease.lock:
                with self.state:
                    if sandbox_id not in self.leases:
                        return False
                    lease.deleting = True
                self.pool.release(lease.prepared)
                with self.state:
                    del self.leases[sandbox_id]
            return True

    @ray.method(concurrency_group="lease")
    def delete_batch(self, sandbox_ids):
        if not 1 <= len(sandbox_ids) <= 32 or len(set(sandbox_ids)) != len(sandbox_ids):
            raise ValueError("batch deletion needs 1 to 32 distinct leases")
        with self._operation(), ExitStack() as locks:
            with self.state:
                leases = {sid: self.leases[sid] for sid in sorted(sandbox_ids)}
            for lease in leases.values():
                locks.enter_context(lease.lock)
            with self.state:
                if any(self.leases.get(sid) is not lease for sid, lease in leases.items()):
                    raise RuntimeError("a batch lease was already deleted")
                for lease in leases.values():
                    lease.deleting = True
            self.pool.release_batch([lease.prepared for lease in leases.values()])
            with self.state:
                for sid in leases:
                    del self.leases[sid]
            return len(leases)

    @ray.method(concurrency_group="control")
    def close(self):
        with self.state:
            self.closing = True
        with self.pool.condition:
            self.pool.closing = True
            self.pool.condition.notify_all()
        with self.state:
            self.state.wait_for(lambda: self.active == 0)
        with self.resources, ExitStack() as leases:
            for lease in self.leases.values():
                leases.callback(self.pool.release, lease.prepared)
            self.leases.clear()
        return True
