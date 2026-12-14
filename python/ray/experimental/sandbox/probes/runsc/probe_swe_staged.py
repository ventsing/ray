"""Benchmark node-local template build, background restore, and task handoff."""

import argparse
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import ExitStack, contextmanager, nullcontext
from dataclasses import dataclass
from datetime import datetime
import hashlib
import json
import math
import os
import re
import select
from pathlib import Path
from queue import Empty, Queue
import shutil
import statistics
import subprocess
from threading import Event, Lock
import tempfile
import time
from uuid import uuid4

from ray.experimental.sandbox._internal.cgroup import SandboxCgroup, SandboxCgroupManager

from probe_swe_checkpoint import (
    APP, GUEST_CLIENT, CheckpointFixture, RestoreController, StdioBridge, stop_workspace_gofer,
)


MIB = 1 << 20
IDLE_MEMORY = 512 * MIB
IDLE_CPU = "max 100000"
TIMEOUT = 40


def millis(seconds):
    return round(seconds * 1000, 3)


def print_result(**result):
    print(json.dumps(result), flush=True)


def parse_cpu_list(value):
    cpus = set()
    for item in value.split(","):
        first, separator, last = item.partition("-")
        start, end = int(first), int(last if separator else first)
        if start < 0 or end < start:
            raise ValueError("invalid CPU list")
        cpus.update(range(start, end + 1))
    return sorted(cpus)


def pin_current_process(cpus):
    requested = set(cpus)
    if not requested <= os.sched_getaffinity(0):
        raise RuntimeError("requested controller CPUs are outside the current affinity")
    for task in Path("/proc/self/task").iterdir():
        try:
            os.sched_setaffinity(int(task.name), requested)
        except ProcessLookupError:
            continue
    if os.sched_getaffinity(0) != requested:
        raise RuntimeError("controller thread did not receive the requested CPU affinity")


def verify_group(group, pid):
    group.verify(pid)
    if group.affinity and os.sched_getaffinity(pid) != set(group.affinity):
        raise RuntimeError(f"Sentry {pid} did not receive sandbox CPUs {group.affinity}")


def cpu_seconds(group):
    sample = dict(line.split() for line in (group / "cpu.stat").read_text().splitlines())
    return int(sample["usage_usec"]) / 1_000_000


def percentiles(values):
    if not values:
        return None
    ordered = sorted(values)
    return {
        "p50_ms": millis(statistics.median(ordered)),
        "p99_ms": millis(ordered[math.ceil(len(ordered) * 0.99) - 1]),
    }


class GuestBridge:
    """A guest client opened at refill time and used once for task delivery."""

    def __init__(self, fixture, sandbox_id, directory, *, one_shot=False, announce=False):
        script = GUEST_CLIENT + 'while IFS= read -r token; do request "$token" || exit 1; '
        if one_shot:
            script += 'case "$token" in task-*) break;; esac; '
        script += 'done'
        if announce:
            script = "printf 'bridge-ready\\n'; " + script
        with (directory / "bridge.log").open("w") as log:
            self.process = subprocess.Popen(
                [*fixture.base, "exec", sandbox_id, "/bin/bash", "-ec", script],
                env=fixture.environment, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=log, text=True, bufsize=1,
            )

    def _line(self):
        if not select.select([self.process.stdout], [], [], TIMEOUT)[0]:
            raise TimeoutError("timed out waiting for the guest bridge")
        line = self.process.stdout.readline()
        if not line:
            raise RuntimeError("guest bridge exited before responding")
        return line

    def wait_for_script(self):
        if self._line().strip() != "bridge-ready":
            raise RuntimeError("unexpected guest bridge readiness marker")

    def response(self, token):
        self.process.stdin.write(token + "\n")
        self.process.stdin.flush()
        return CheckpointFixture.parse_response(self._line(), token)

    def finish(self):
        """Release transport streams after the final reply without waiting for process exit."""
        try:
            self.process.stdin.close()
        finally:
            self.process.stdout.close()

    def close(self):
        try:
            self.finish()
        finally:
            try:
                self.process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()


@dataclass(frozen=True)
class Unstarted:
    sandbox_id: str
    directory: Path
    pid: int
    stdio: StdioBridge | None


@dataclass(frozen=True)
class Prepared:
    sandbox_id: str
    group: SandboxCgroup
    pid: int
    restore_seconds: float
    launch_seconds: float
    restore_cpu_seconds: float
    idle_memory_bytes: int
    bridge: GuestBridge | StdioBridge | None
    restore_started_at: float
    guest_ready_at: float
    bundle_seconds: float
    placement_seconds: float
    bridge_start_seconds: float
    diagnostics: dict | None
    workspace_gofer: subprocess.Popen | None = None


def debug_records(path):
    decoder = json.JSONDecoder()
    data = path.read_text(errors="replace")
    offset = 0
    while (start := data.find('{"msg":', offset)) >= 0:
        try:
            record, offset = decoder.raw_decode(data, start)
        except json.JSONDecodeError:
            # Sentry may still be appending to this file after guest readiness.
            offset = start + 1
            continue
        yield record


def restore_diagnostics(directory, timing, script_wait, guest_reply):
    timing.update({
        name: int(value) for name, value in (
            line.split() for line in (directory / "launcher.timings").read_text().splitlines()
        )
    })
    results = {
        "spawn_to_launcher": (timing["entry"] - timing["spawn"]) / 1e9,
        "launcher_to_exec": (timing["before_exec"] - timing["entry"]) / 1e9,
        "exec_to_wait_done": (timing["wait_done"] - timing["before_exec"]) / 1e9,
        "launcher_return": (timing["pid_read_begin"] - timing["wait_done"]) / 1e9,
        "read_pid": (timing["pid_read_end"] - timing["pid_read_begin"]) / 1e9,
    }
    if "restore_cli_cpu_us" in timing:
        results["restore_cli_cpu"] = timing["restore_cli_cpu_us"] / 1e6
    if script_wait is None:
        results["guest_stdio_receive"] = guest_reply
    else:
        results["guest_script_ready"] = script_wait
        results["guest_loopback_probe"] = guest_reply
    debug = directory / "restore.debug.json"
    if debug.is_file():
        milestones = {}
        prefixes = {
            "Args:": "cli_args", "Starting sandbox:": "sentry_spawn",
            "Sandbox started, PID:": "sentry_started", "Restore sandbox ": "restore_enter",
        }
        for entry in debug_records(debug):
            raw = entry["msg"]
            message = raw.partition("] ")[2] or raw
            for prefix, name in prefixes.items():
                if name not in milestones and message.startswith(prefix):
                    milestones[name] = datetime.fromisoformat(entry["time"].replace("Z", "+00:00")).timestamp()
        boot = directory / "boot.debug.json"
        if boot.is_file():
            restore_prefix = "Timer for Restore: Timeline Restore"
            boot_prefix = "Timer for runsc boot: Timeline runsc boot"
            for entry in debug_records(boot):
                raw = entry["msg"]
                message = raw.partition("] ")[2] or raw
                if message.startswith("Kernel load stats:"):
                    match = re.search(r"Decode timing \(ns\): prepare=(\d+) objects=(\d+) callbacks=(\d+)",
                                      message)
                    if match:
                        for name, elapsed in zip(("prepare", "objects", "callbacks"), match.groups()):
                            results[f"decode_{name}"] = int(elapsed) / 1e9
                if message.startswith(restore_prefix):
                    suffix = message.removeprefix(restore_prefix)
                    allowed_timelines = ("", "/kernel load")
                elif message.startswith(boot_prefix):
                    suffix = message.removeprefix(boot_prefix)
                    allowed_timelines = ("",)
                else:
                    continue
                timeline, delimiter, midpoint = suffix.partition(" reached midpoint ")
                if not delimiter or timeline not in allowed_timelines:
                    continue
                label, _, remainder = midpoint.partition(" at ")
                _, _, nanos = remainder.rpartition("(unix nanos: ")
                if nanos.endswith(")"):
                    milestones[timeline + label] = int(nanos[:-1]) / 1e9
        milestones["exit"] = timing["wait_done_unix"] / 1e9
        for name, begin, end in (
            ("log_args_to_sentry_spawn", "cli_args", "sentry_spawn"),
            ("log_sentry_spawn", "sentry_spawn", "sentry_started"),
            ("log_sentry_started_to_restore", "sentry_started", "restore_enter"),
            ("log_restore_enter_to_exit", "restore_enter", "exit"),
            ("log_restore_enter_to_sentry_rpc", "restore_enter", "cm.Restore RPC"),
            ("log_restore_enter_to_control_server", "restore_enter", "control server started"),
            ("log_go_start_to_loader", "Go code running", "creating loader"),
            ("log_go_start_to_subcommand", "Go code running", "boot subcommand dispatched"),
            ("log_boot_cpuid", "boot subcommand dispatched", "CPUID initialized"),
            ("log_boot_ring0_and_host_info", "CPUID initialized", "host info read"),
            ("log_boot_read_spec", "host info read", "spec read"),
            ("log_boot_chroot", "spec read", "chroot set up"),
            ("log_boot_prepare_caps", "chroot set up", "sandbox capabilities computed"),
            ("log_boot_apply_caps", "sandbox capabilities computed", "capabilities applied"),
            ("log_boot_caps_to_loader", "capabilities applied", "creating loader"),
            ("log_create_loader", "creating loader", "loader created"),
            ("log_loader_to_control_server", "loader created", "control server started"),
            ("log_control_server_to_restore_rpc", "control server started", "cm.Restore RPC"),
            ("log_sentry_rpc_to_kernel_load", "cm.Restore RPC", "loading kernel"),
            ("log_kernel_load", "loading kernel", "kernel loaded"),
            ("log_kernel_cpuid_read", "loading kernel", "/kernel loadCPUID loaded"),
            ("log_kernel_cpuid_check", "/kernel loadCPUID loaded", "/kernel loadCPUID checked"),
            ("log_kernel_decode", "/kernel loadCPUID checked", "/kernel loadKernel loaded"),
            ("log_kernel_wait_async_memory", "/kernel loadKernel loaded",
             "/kernel loadMain MemoryFile loading started"),
            ("log_kernel_memory_to_vfs_complete", "/kernel loadMain MemoryFile loading started",
             "/kernel loadVFS restored"),
            ("log_kernel_vfs_to_verified", "/kernel loadVFS restored", "kernel loaded"),
            ("log_kernel_loaded_to_start", "kernel loaded", "Starting sandbox"),
            ("log_sentry_start_to_cli_exit", "Starting sandbox", "exit"),
        ):
            if begin in milestones and end in milestones and milestones[end] >= milestones[begin]:
                results[name] = milestones[end] - milestones[begin]
    return results


class SnapshotRuntime:
    """Restore, hand off, and recycle independent instances from a node-local snapshot."""

    def __init__(self, fixture, expected, *, bridge=False, launcher=None, retire_bridge=False, diagnostic=None, wait_via_pidfd=False, prebound=False, profile_phase_cpu=False):
        if diagnostic and (not bridge or not launcher):
            raise ValueError("restore diagnostics require the cgroup launcher and guest bridge")
        self.fixture = fixture
        self.expected = expected
        self.bridge = bridge
        self.launcher = launcher
        self.retire_bridge = retire_bridge
        self.diagnostic = diagnostic
        self.wait_via_pidfd = wait_via_pidfd
        self.prebound = prebound
        self.profile_phase_cpu = profile_phase_cpu
        self.phase_lock = Lock()
        self.phase_totals = dict.fromkeys((
            "recycled", "restore_leaf_cpu", "delete_leaf_cpu", "delete_cli_cpu",
            "delete_wall", "recycle_wall",
        ), 0)

    def phase_stats(self):
        with self.phase_lock:
            return dict(self.phase_totals)

    def precreate(self, group):
        sandbox_id = f"ray-sandbox-{uuid4().hex[:12]}"
        directory = self.fixture.bundle(sandbox_id)
        stdio = StdioBridge() if self.fixture.readiness else None
        try:
            pid = self.fixture.launch(
                "create", sandbox_id, directory, group=group, launcher=self.launcher,
                wait_via_pidfd=self.wait_via_pidfd, stdio=stdio,
            )
            verify_group(group, pid)
            return Unstarted(sandbox_id, directory, pid, stdio)
        except BaseException:
            try:
                if stdio:
                    stdio.close()
            finally:
                self.fixture.run("delete", "--force", sandbox_id, check=False)
            raise

    def discard_precreated(self, precreated):
        try:
            self.fixture.run("delete", "--force", precreated.sandbox_id)
        finally:
            if precreated.stdio:
                precreated.stdio.close()

    def restore(self, group, *, precreated=None, controller=None):
        """Restore in a delegated leaf and publish after the guest responds."""
        sandbox_id = f"ray-sandbox-{uuid4().hex[:12]}" if precreated is None else precreated.sandbox_id
        start = time.monotonic()
        cpu_at_start = cpu_seconds(group.path)
        bridge = None
        stdio = None
        timing = {} if self.diagnostic else None
        try:
            if self.fixture.readiness:
                stdio = StdioBridge() if precreated is None else precreated.stdio
                if self.fixture.readiness == "stdio":
                    bridge = stdio
                    refill_token = f"refill-{sandbox_id}"
                    stdio.send(refill_token)
            directory = self.fixture.bundle(sandbox_id) if precreated is None else precreated.directory
            bundled = time.monotonic()
            if controller:
                if precreated is None or timing is not None:
                    raise ValueError("controller expects a pre-created sandbox with diagnostics disabled")
                pid = controller.restore(sandbox_id)
            else:
                pid = self.fixture.launch(
                    "background", sandbox_id, directory, group=group, launcher=self.launcher,
                    diagnostic=timing, debug_restore=self.diagnostic == "runsc",
                    wait_via_pidfd=self.wait_via_pidfd, stdio=stdio,
                )
            if stdio:
                stdio.release_guest_ends()
            launched = time.monotonic()
            verify_group(group, pid)
            if precreated is not None and pid != precreated.pid:
                raise RuntimeError("restore replaced the pre-created Sentry")
            placement_checked = time.monotonic()
            bridge_started = placement_checked
            script_ready = None
            if bridge is stdio and stdio is not None:
                reply = stdio.receive(refill_token)
            elif self.bridge:
                bridge = GuestBridge(
                    self.fixture, sandbox_id, directory, one_shot=self.retire_bridge, announce=timing is not None,
                )
                bridge_started = time.monotonic()
                if timing is not None:
                    bridge.wait_for_script()
                    script_ready = time.monotonic()
                reply = bridge.response("refill")
            else:
                reply = self.fixture.response(sandbox_id, "refill")
            if reply != (self.expected, 2):
                raise RuntimeError(f"unexpected readiness response from {sandbox_id}")
            ready = time.monotonic()
            if stdio is not None and stdio is not bridge:
                stdio.close()
            diagnostics = None if timing is None else restore_diagnostics(
                directory, timing, None if script_ready is None else script_ready - bridge_started,
                ready - (bridge_started if script_ready is None else script_ready),
            )
            return Prepared(
                sandbox_id, group, pid, ready - start, launched - start,
                cpu_seconds(group.path) - cpu_at_start,
                int((group.path / "memory.current").read_text()), bridge,
                start, ready, bundled - start, placement_checked - launched,
                bridge_started - placement_checked, diagnostics,
            )
        except BaseException:
            try:
                with ExitStack() as cleanup:
                    if bridge is not None:
                        cleanup.callback(bridge.close)
                    if stdio is not None and stdio is not bridge:
                        cleanup.callback(stdio.close)
            finally:
                self.fixture.run("delete", "--force", sandbox_id, check=False)
            raise

    def handoff(self, prepared, request_number, *, cpu=None, memory=None):
        """Apply task cgroup limits, then prove the guest received its request."""
        if cpu is None:
            cpu = 1 + request_number % 2
        if memory is None:
            memory = (256 if request_number % 2 == 0 else 384) * MIB
        quota = round(cpu * 100000)
        page = os.sysconf("SC_PAGE_SIZE")
        if quota < 1000 or memory < page or memory % page:
            raise ValueError("CPU requires at least 0.01 cores and memory must be page-aligned")
        cpu_max = f"{quota} 100000"
        path = prepared.group.path
        if self.prebound:
            bound = prepared.group
            if bound.limits["cpu.max"] != cpu_max or bound.limits["memory.max"] != str(memory):
                raise RuntimeError("request limits differ from the preconfigured cgroup slot")
        else:
            if int((path / "memory.current").read_text()) > memory:
                raise RuntimeError(f"requested memory is below live usage for {prepared.sandbox_id}")
            (path / "cpu.max").write_text(cpu_max)
            (path / "memory.max").write_text(str(memory))
            bound = SandboxCgroup(path, {**prepared.group.limits, "cpu.max": cpu_max, "memory.max": str(memory)},
                                  prepared.group.affinity)
        verify_group(bound, prepared.pid)
        bound_at = time.monotonic()
        token = f"task-{request_number}"
        if prepared.bridge is None:
            reply = self.fixture.response(prepared.sandbox_id, token)
        else:
            reply = prepared.bridge.response(token)
        if reply != (self.expected, 3):
            raise RuntimeError(f"unexpected task response from {prepared.sandbox_id}")
        if prepared.bridge is not None and self.retire_bridge:
            prepared.bridge.finish()
        return bound_at

    def recycle(self, prepared):
        """Delete the instance before making the leaf available for another restore."""
        if self.profile_phase_cpu:
            directory = self.fixture.workdir / prepared.sandbox_id
            path = prepared.group.path
            recycle_start = time.monotonic()
        try:
            if prepared.bridge is not None:
                prepared.bridge.close()
        finally:
            if self.profile_phase_cpu:
                leaf_start = cpu_seconds(path)
                delete_start = time.monotonic()
                delete_cli_cpu = self.fixture.profile_delete(prepared.sandbox_id, directory)
                delete_wall = time.monotonic() - delete_start
                delete_leaf_cpu = cpu_seconds(path) - leaf_start
            else:
                self.fixture.run("delete", "--force", prepared.sandbox_id)
        self.finish_recycle(prepared)
        if self.profile_phase_cpu:
            recycle_wall = time.monotonic() - recycle_start
            with self.phase_lock:
                self.phase_totals["recycled"] += 1
                self.phase_totals["restore_leaf_cpu"] += prepared.restore_cpu_seconds
                self.phase_totals["delete_leaf_cpu"] += delete_leaf_cpu
                self.phase_totals["delete_cli_cpu"] += delete_cli_cpu
                self.phase_totals["delete_wall"] += delete_wall
                self.phase_totals["recycle_wall"] += recycle_wall

    def recycle_batch(self, prepared):
        """Run OCI deletion for a group with one CLI invocation."""
        if self.profile_phase_cpu:
            raise ValueError("batch deletion has no per-instance CLI CPU accounting")
        for item in prepared:
            if item.bridge is not None:
                item.bridge.close()
        ids = [item.sandbox_id for item in prepared]
        result = self.fixture.run("delete", "--force", *ids, check=False)
        if result.returncode:
            # A multi-ID delete stops at the first error. Force delete is idempotent.
            with ExitStack() as retries:
                for sandbox_id in ids:
                    retries.callback(self.fixture.run, "delete", "--force", sandbox_id)
        for item in prepared:
            self.finish_recycle(item)

    def finish_recycle(self, prepared):
        directory = self.fixture.workdir / prepared.sandbox_id
        path = prepared.group.path
        if prepared.workspace_gofer is not None:
            stop_workspace_gofer(prepared.workspace_gofer)
        deadline = time.monotonic() + 2
        while (path / "cgroup.procs").read_text().strip():
            if time.monotonic() >= deadline:
                raise RuntimeError(f"deleted sandbox still occupies {path}")
            time.sleep(0.001)
        if not self.prebound:
            (path / "cpu.max").write_text(IDLE_CPU)
            (path / "memory.max").write_text(str(IDLE_MEMORY))
        if directory.exists():
            shutil.rmtree(directory)


class RestoredPool(SnapshotRuntime):
    """Keep every available slot filled for the fixed-size benchmark."""

    def __init__(self, fixture, expected, slots, *, defer_refill=False, bridge=False, launcher=None):
        super().__init__(fixture, expected, bridge=bridge, launcher=launcher)
        self.free = Queue()
        self.ready = Queue()
        self.stop = Event()
        self.deferred = slots[0] if defer_refill else None
        if not defer_refill:
            for group in slots:
                self.free.put(group)

    def produce(self):
        while not self.stop.is_set():
            try:
                group = self.free.get(timeout=0.05)
            except Empty:
                continue
            if self.stop.is_set():
                return
            try:
                prepared = self.restore(group)
            except Exception as error:
                self.ready.put(error)
                self.stop.set()
                raise
            self.ready.put(prepared)

    def acquire(self):
        """Get a ready sandbox immediately, or wait for a producer."""
        try:
            item = self.ready.get_nowait()
            hit = True
        except Empty:
            if self.deferred is not None:
                self.free.put(self.deferred)
            item = self.ready.get(timeout=TIMEOUT)
            hit = False
        if isinstance(item, Exception):
            raise RuntimeError("snapshot refill failed") from item
        return item, hit

    def recycle(self, prepared, reuse=True):
        super().recycle(prepared)
        if reuse:
            self.free.put(prepared.group)

    @contextmanager
    def workers(self, count):
        with ThreadPoolExecutor(max_workers=count) as executor:
            futures = [executor.submit(self.produce) for _ in range(count)]
            try:
                yield
            finally:
                self.stop.set()
                wait(futures)
                with ExitStack() as cleanup:
                    for future in futures:
                        cleanup.callback(future.result)
                    while not self.ready.empty():
                        item = self.ready.get_nowait()
                        if isinstance(item, Prepared):
                            cleanup.callback(self.recycle, item, reuse=False)


@contextmanager
def cgroup_slots(root, count, sandbox_cpus=(), task_limits=None):
    start = time.monotonic()
    root.mkdir()
    with ExitStack() as cleanup:
        cleanup.callback(root.rmdir)
        if sandbox_cpus:
            (root / "cpuset.cpus").write_text(",".join(str(cpu) for cpu in sandbox_cpus))
            if parse_cpu_list((root / "cpuset.cpus.effective").read_text().strip()) != list(sandbox_cpus):
                raise RuntimeError("sandbox CPUs differ from the effective cgroup CPU set")
        (root / "cgroup.subtree_control").write_text("+cpu +memory +cpuset" if sandbox_cpus else "+cpu +memory")
        manager = SandboxCgroupManager(str(root))
        cpu, memory = task_limits or (0, IDLE_MEMORY)
        manager.check(cpu or 1, memory)
        groups = []
        for _ in range(count):
            group = manager.allocate(f"ray-sandbox-{uuid4().hex[:12]}", cpu, memory, [])
            cleanup.callback(group.release)
            if task_limits is None:
                (group.path / "cpu.max").write_text(IDLE_CPU)
            if sandbox_cpus:
                if parse_cpu_list((group.path / "cpuset.cpus.effective").read_text().strip()) != list(sandbox_cpus):
                    raise RuntimeError("sandbox slot did not inherit the sandbox CPU set")
                group.affinity = list(sandbox_cpus)
            groups.append(group)
        print_result(stage="cgroup_slots", slots=count, create_ms=millis(time.monotonic() - start),
                     sandbox_cpus=list(sandbox_cpus))
        yield groups


def run_case(fixture, expected, slots, case, args):
    pool = RestoredPool(
        fixture, expected, slots, defer_refill=case == "empty", bridge=args.transport == "bridge",
        launcher=os.environ["BENCH_CLONE_LAUNCHER"] if args.placement == "clone3" else None,
    )
    primed = set()

    def trial(index):
        start = time.monotonic()
        prepared, hit = pool.acquire()
        acquired = time.monotonic()
        try:
            bound = pool.handoff(prepared, index)
            responded = time.monotonic()
        finally:
            pool.recycle(prepared, reuse=case == "steady")
        return {
            "hit": hit, "wait": acquired - start, "bind": bound - acquired,
            "response": responded - start,
            "handoff": responded - acquired,
            "refill": prepared.restore_seconds, "restore_launch": prepared.launch_seconds,
            "from_refill": prepared.sandbox_id not in primed,
        }

    with pool.workers(1 if case == "empty" else args.producers):
        if case != "empty":
            ready = []
            try:
                for _ in slots:
                    ready.append(pool.acquire()[0])
            finally:
                for prepared in ready:
                    pool.ready.put(prepared)
            primed = {prepared.sandbox_id for prepared in ready}
            if case == "hit" and len(ready) > 1:
                fixture.run("exec", ready[0].sandbox_id, "/bin/sh", "-ec", "touch /testbed/.staged-private")
                fixture.run("exec", ready[1].sandbox_id, "/bin/sh", "-ec", "test ! -e /testbed/.staged-private")
                print_result(stage="isolation", per_instance_overlay=True)
            print_result(
                stage="pool_primed", case=case, slots=len(slots),
                restore=percentiles([prepared.restore_seconds for prepared in ready]),
                restore_launch=percentiles([prepared.launch_seconds for prepared in ready]),
            )
        if case == "steady" and args.start_at:
            delay = args.start_at - time.time()
            if delay <= 0:
                raise RuntimeError("synchronized start time passed before steady pool was ready")
            time.sleep(delay)

        samples = {"hit": len(slots), "steady": args.iterations, "empty": args.empty_iterations}[case]
        concurrency = 1 if case == "empty" else args.clients
        with ThreadPoolExecutor(max_workers=concurrency) as clients:
            wall_start = time.time()
            start = time.monotonic()
            results = list(clients.map(trial, range(samples)))
            seconds = time.monotonic() - start
            wall_end = time.time()

    delivered_hits = [result for result in results if result["hit"]]
    delivered_misses = [result for result in results if not result["hit"]]
    refilled = [result["refill"] for result in results if result["from_refill"]]
    print_result(
        stage=case, transport=args.transport, placement=args.placement,
        samples=samples, clients=concurrency, slots=len(slots),
        producers=1 if case == "empty" else args.producers,
        ready_hits=len(delivered_hits), waited=len(delivered_misses),
        first_response=percentiles([r["response"] for r in results]),
        hit_response=percentiles([r["response"] for r in delivered_hits]),
        waited_response=percentiles([r["response"] for r in delivered_misses]),
        queue_wait=percentiles([r["wait"] for r in results]),
        cgroup_bind=percentiles([r["bind"] for r in results]),
        handoff=percentiles([r["handoff"] for r in results]),
        refill=percentiles(refilled), refilled_delivered=len(refilled),
        restore_launch=percentiles([r["restore_launch"] for r in results if r["from_refill"]]),
        cycles_per_second=round(samples / seconds, 3),
        refill_delivered_per_second=round(len(refilled) / seconds, 3),
        wall_start=wall_start, wall_end=wall_end,
    )


def compare_precreated(fixture, expected, group, launcher, iterations, controller):
    runtime = SnapshotRuntime(fixture, expected, bridge=True, launcher=launcher,
                              retire_bridge=True, wait_via_pidfd=True)
    modes = ("direct", "precreated", "controller") if controller else ("direct", "precreated")
    samples = {mode: [] for mode in modes}
    for index in range(iterations):
        offset = index % len(modes)
        for mode in modes[offset:] + modes[:offset]:
            begin = time.monotonic()
            precreated = None
            idle_memory = None
            if mode != "direct":
                precreated = runtime.precreate(group)
                if index == 0:
                    try:
                        state = json.loads(fixture.run("state", precreated.sandbox_id).stdout)
                        if state["status"] != "created" or state["pid"] != precreated.pid:
                            raise RuntimeError("pre-created sandbox is not waiting to start")
                    except BaseException:
                        try:
                            fixture.run("delete", "--force", precreated.sandbox_id, check=False)
                        finally:
                            if precreated.stdio:
                                precreated.stdio.close()
                        raise
                idle_memory = int((group.path / "memory.current").read_text())
            restore_begin = time.monotonic()
            prepared = runtime.restore(
                group, precreated=precreated, controller=controller if mode == "controller" else None,
            )
            try:
                runtime.handoff(prepared, index, cpu=1, memory=256 * MIB)
                delivered = time.monotonic()
                samples[mode].append((restore_begin - begin, prepared.launch_seconds,
                                      delivered - restore_begin, delivered - begin, idle_memory))
            finally:
                runtime.recycle(prepared)
    for mode, rows in samples.items():
        idle = [row[4] for row in rows if row[4] is not None]
        print_result(
            stage="precreate_comparison", mode=mode, samples=len(rows),
            preparation=percentiles([row[0] for row in rows]),
            restore_launch=percentiles([row[1] for row in rows]),
            restore_through_handoff=percentiles([row[2] for row in rows]),
            inclusive_through_handoff=percentiles([row[3] for row in rows]),
            idle_mib=round(statistics.median(idle) / MIB, 2) if idle else None,
        )


def build_template(fixture, *, rootfs_digest=None):
    start = time.monotonic()
    if rootfs_digest is None:
        rootfs = fixture.manager.get_rootfs_image(fixture.image)
        with open(rootfs, "rb") as image:
            rootfs_digest = hashlib.file_digest(image, "sha256").hexdigest()
    runsc = subprocess.check_output([fixture.base[0], "--version"], text=True).splitlines()[0]
    init = hashlib.sha256(fixture.app.encode()).hexdigest()
    expected = fixture.build_template()
    print_result(
        stage="template", rootfs_sha256=rootfs_digest, init_sha256=init,
        runtime=runsc, format=fixture.state_engine, overlay=fixture.overlay,
        placement=os.environ.get("HOSTNAME"), elapsed_ms=millis(time.monotonic() - start),
    )
    return expected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--placement", choices=("migrate", "clone3"), default="migrate")
    parser.add_argument("--transport", choices=("exec", "bridge"), default="exec")
    parser.add_argument("--slots", type=int, default=24)
    parser.add_argument("--producers", type=int, default=8)
    parser.add_argument("--clients", type=int, default=8)
    parser.add_argument("--iterations", type=int, default=400)
    parser.add_argument("--empty-iterations", type=int, default=8)
    parser.add_argument("--start-at", type=float, default=0)
    parser.add_argument("--case", choices=("hit", "steady", "empty", "all", "compare-precreated"), default="all")
    parser.add_argument("--state-engine", choices=("wire", "graph"))
    parser.add_argument("--readiness", choices=("exec", "stdio"))
    parser.add_argument("--runsc", default="runsc")
    parser.add_argument("--restore-controller", action="store_true")
    args = parser.parse_args()
    if min(args.slots, args.producers, args.clients, args.iterations, args.empty_iterations) < 1:
        parser.error("counts must be positive")
    if (args.readiness or args.restore_controller) and args.case != "compare-precreated":
        parser.error("readiness or controller mode requires compare-precreated")
    pod = Path("/hostcg/kubepods/burstable") / ("pod" + os.environ["POD_UID"])
    with tempfile.TemporaryDirectory(prefix="swe-staged-") as directory:
        fixture = CheckpointFixture(Path(directory), state_engine=args.state_engine, readiness=args.readiness,
                                    runsc=args.runsc)
        expected = build_template(fixture)
        if args.case == "compare-precreated":
            if args.placement != "clone3":
                parser.error("compare-precreated requires the clone3 launcher")
            root = pod / f"bench-swe-{uuid4().hex[:12]}"
            service = RestoreController(fixture) if args.restore_controller else nullcontext()
            with cgroup_slots(root, 1) as slots, service as controller:
                compare_precreated(fixture, expected, slots[0], os.environ["BENCH_CLONE_LAUNCHER"],
                                   args.empty_iterations, controller)
            return
        cases = ("hit", "steady", "empty") if args.case == "all" else (args.case,)
        for case in cases:
            root = pod / f"bench-swe-{uuid4().hex[:12]}"
            with cgroup_slots(root, 1 if case == "empty" else args.slots) as slots:
                run_case(fixture, expected, slots, case, args)


if __name__ == "__main__":
    main()
