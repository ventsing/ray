"""Replay a timed workload against a fixed or elastic snapshot restore pool."""

import argparse
from collections import deque
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
import math
import os
from pathlib import Path
import statistics
import tempfile
from threading import Condition
import time
from uuid import uuid4

from probe_swe_staged import (
    CheckpointFixture, MIB, TIMEOUT, SnapshotRuntime, build_template, cgroup_slots, cpu_seconds,
    millis, percentiles, print_result,
)


TICK = 0.05
WINDOW = 0.25
SHRINK_DELAY = 0.8
TRACE = (
    ("quiet", 2, 8),
    ("burst", 1.25, 120),
    ("sustained", 4, 60),
    ("recovery", 2, 8),
    ("idle", 2, 0),
)


@dataclass(frozen=True)
class RestoreSample:
    elapsed: float
    launch: float
    memory: int


class ElasticPool:
    """Regulate ready inventory while preserving leases and the node's slot cap."""

    def __init__(self, runtime, slots, *, minimum, producers, memory_budget, fixed, controller=None):
        self.runtime = runtime
        self.capacity = len(slots)
        self.free = deque(slots)
        self.staged = deque()
        self.staged_restored = 0
        self.controller = controller
        self.idle = deque()
        self.condition = Condition()
        self.minimum = self.capacity if fixed else minimum
        self.target = self.minimum
        self.producers = producers
        self.memory_budget = memory_budget
        self.root = slots[0].path.parent
        self.fixed = fixed
        self.arrivals = deque()
        self.restore_samples = deque(maxlen=64)
        self.restore_cpu = 0.0
        self.down_since = None
        self.hint_target = 0
        self.hint_until = 0.0
        self.waiters = deque()
        self.restoring = 0
        self.retiring = 0
        self.started = 0
        self.finished = 0
        self.evicted = 0
        self.recycle_pending = deque()
        self.closing = False
        self.failure = None

    def offer(self):
        with self.condition:
            self.arrivals.append(time.monotonic())

    def reserve(self, count, deadline):
        """Accept a short-lived inventory request from the task dispatcher."""
        with self.condition:
            self.hint_target = count
            self.hint_until = deadline

    def stage(self, count=1):
        with self.condition:
            self.check()
            if (self.closing or self.target or self.staged or self.waiters or self.restoring
                    or not 1 <= count <= len(self.free)):
                raise RuntimeError("pre-create requires an idle zero-inventory executor with enough free slots")
            groups = [self.free.popleft() for _ in range(count)]
            if count == 1:
                try:
                    self.staged.append((groups[0], self.runtime.precreate(groups[0])))
                except Exception as error:
                    self.failure = error
                    self.condition.notify_all()
                    raise
            else:
                with ThreadPoolExecutor(max_workers=min(count, self.producers)) as executor:
                    pending = [(group, executor.submit(self.runtime.precreate, group)) for group in groups]
                    for group, future in pending:
                        try:
                            self.staged.append((group, future.result()))
                        except Exception as error:
                            self.failure = error
                self.condition.notify_all()
                self.check()

    def acquire(self):
        with self.condition:
            if not self.idle and self.recycle_pending:
                self.idle.append(self.recycle_pending.popleft())
            ticket = object()
            hit = bool(self.idle) and not self.waiters
            self.waiters.append(ticket)
            self.condition.notify_all()
            try:
                if not self.condition.wait_for(
                    lambda: self.failure or self.closing or (
                        self.idle and self.waiters[0] is ticket
                    ), TIMEOUT,
                ):
                    raise TimeoutError("timed out waiting for a restored instance")
                self.check()
                if self.closing:
                    raise RuntimeError("pool is closing")
                return self.idle.popleft(), hit
            finally:
                self.waiters.remove(ticket)
                self.condition.notify_all()

    def check(self):
        if self.failure is not None:
            raise RuntimeError("snapshot pool failed") from self.failure

    def release(self, prepared):
        self.runtime.recycle(prepared)
        with self.condition:
            self.free.append(prepared.group)
            self.condition.notify_all()

    def release_batch(self, prepared):
        self.runtime.recycle_batch(prepared)
        with self.condition:
            self.free.extend(item.group for item in prepared)
            self.condition.notify_all()

    def can_restore(self):
        supply = len(self.idle) + self.restoring
        return (self.free or self.staged) and supply < max(len(self.waiters), self.target)

    def produce(self):
        try:
            while True:
                with self.condition:
                    self.condition.wait_for(
                        lambda: self.closing or self.failure or self.recycle_pending or self.can_restore(),
                    )
                    if self.closing or self.failure:
                        return
                    if self.recycle_pending:
                        prepared = self.recycle_pending.popleft()
                        self.retiring += 1
                        group = None
                    else:
                        if self.staged:
                            group, precreated = self.staged.popleft()
                        else:
                            group, precreated = self.free.popleft(), None
                        self.restoring += 1
                        self.started += 1
                if group is None:
                    self.release(prepared)
                    with self.condition:
                        self.retiring -= 1
                        self.evicted += 1
                    continue
                if precreated is None:
                    prepared = self.runtime.restore(group)
                else:
                    prepared = self.runtime.restore(group, precreated=precreated, controller=self.controller)
                with self.condition:
                    self.restoring -= 1
                    self.finished += 1
                    if precreated is not None:
                        self.staged_restored += 1
                    self.restore_samples.append(RestoreSample(
                        prepared.restore_seconds, prepared.launch_seconds, prepared.idle_memory_bytes,
                    ))
                    self.restore_cpu += prepared.restore_cpu_seconds
                    if self.closing or (len(self.idle) >= self.target and not self.waiters):
                        self.recycle_pending.append(prepared)
                    else:
                        self.idle.append(prepared)
                    self.condition.notify_all()
        except BaseException as failure:
            with self.condition:
                self.failure = failure
                self.condition.notify_all()
            raise

    def reconcile(self):
        now = time.monotonic()
        memory = int((self.root / "memory.current").read_text())
        with self.condition:
            self.check()
            while self.arrivals and self.arrivals[0] <= now - WINDOW:
                self.arrivals.popleft()
            memory_cap = self.capacity
            pressure = False
            if not self.fixed:
                observed = sorted(sample.elapsed for sample in self.restore_samples)
                lead = observed[math.ceil(0.95 * len(observed)) - 1] if observed else TICK
                rate = len(self.arrivals) / WINDOW
                reserve = self.hint_target if now < self.hint_until else 0
                desired = min(self.capacity, max(
                    self.minimum, reserve, math.ceil(rate * (lead + TICK) * 1.5),
                ))
                sizes = sorted(sample.memory for sample in self.restore_samples)
                if sizes:
                    unit = max(MIB, sizes[math.ceil(0.9 * len(sizes)) - 1])
                    other_memory = max(0, memory - len(self.idle) * unit)
                    memory_cap = min(self.capacity, max(0, self.memory_budget - other_memory) // unit)
                pressure = memory_cap < desired
                proposed = min(desired, memory_cap)
                if proposed > self.target or self.target > memory_cap:
                    self.target = proposed
                    self.down_since = None
                elif proposed < self.target:
                    if self.down_since is None:
                        self.down_since = now
                    if now - self.down_since >= SHRINK_DELAY:
                        self.target = proposed
                        self.down_since = None
                else:
                    self.down_since = None
                # A waiter owns the right to consume a ready instance before trimming.
                if not self.waiters:
                    excess = min(self.producers, len(self.idle) - self.target)
                    for _ in range(max(0, excess)):
                        self.recycle_pending.append(self.idle.pop())
            state = {
                "target": self.target, "idle": len(self.idle), "restoring": self.restoring,
                "waiting": len(self.waiters), "memory_mib": memory / MIB,
                "retiring": self.retiring + len(self.recycle_pending),
                "memory_pressure": pressure, "memory_cap": memory_cap,
                "occupied": self.capacity - len(self.free),
                "restores_started": self.started, "restores_finished": self.finished,
                "evicted": self.evicted,
            }
            self.condition.notify_all()
        return state

    def wait_ready(self):
        with self.condition:
            if not self.condition.wait_for(lambda: len(self.idle) >= self.target or self.failure, TIMEOUT):
                raise TimeoutError("timed out priming snapshot pool")
            self.check()

    @contextmanager
    def workers(self):
        with ThreadPoolExecutor(max_workers=self.producers) as executor:
            futures = [executor.submit(self.produce) for _ in range(self.producers)]
            try:
                yield
            finally:
                with self.condition:
                    self.closing = True
                    self.condition.notify_all()
                # Producers finish publishing or queue their result for cleanup.
                wait(futures)
                with ExitStack() as cleanup:
                    for future in futures:
                        cleanup.callback(future.result)
                    for _, staged in self.staged:
                        cleanup.callback(self.runtime.discard_precreated, staged)
                    for prepared in [*self.idle, *self.recycle_pending]:
                        cleanup.callback(self.release, prepared)


def drive(pool, args):
    phases = []
    offset = 0.0
    arrivals = deque()
    for label, duration, rate in TRACE:
        phases.append((label, offset, offset + duration, rate))
        arrivals.extend((offset + index / rate, label) for index in range(round(duration * rate)))
        offset += duration

    hints = deque()
    if args.hint_idle:
        hints.extend(
            (max(0, begin - args.hint_lead_seconds), end)
            for label, begin, end, _ in phases if label == "burst"
        )

    def task(index, offered_at):
        ready, hit = pool.acquire()
        try:
            pool.runtime.handoff(ready, index)
            return hit, time.monotonic() - offered_at
        finally:
            pool.release(ready)

    pending = []
    samples = []
    with pool.workers(), ThreadPoolExecutor(max_workers=args.clients) as clients:
        pool.wait_ready()
        if args.start_at:
            pause = args.start_at - time.time()
            if pause <= 0:
                raise RuntimeError("trace start time passed before the pool was ready")
            time.sleep(pause)
        start = time.monotonic()
        wall_start = time.time()
        subtree_cpu = cpu_seconds(pool.root)
        pod_cpu = cpu_seconds(pool.root.parent)
        restored_at_start = pool.finished
        restore_cpu_at_start = pool.restore_cpu
        index = 0
        next_tick = 0.0
        while arrivals or time.monotonic() - start < offset:
            now = time.monotonic() - start
            while hints and hints[0][0] <= now:
                _, until = hints.popleft()
                pool.reserve(args.hint_idle, start + until)
            if now >= next_tick:
                samples.append((now, pool.reconcile()))
                next_tick = now + TICK
            while arrivals and arrivals[0][0] <= now:
                scheduled, phase = arrivals.popleft()
                pool.offer()
                pending.append((phase, clients.submit(task, index, start + scheduled)))
                index += 1
            deadline = min(next_tick, arrivals[0][0]) if arrivals else next_tick
            time.sleep(max(0, min(TICK, start + deadline - time.monotonic())))
        records = [(phase, future.result()) for phase, future in pending]
        samples.append((time.monotonic() - start, pool.reconcile()))
        pod_elapsed = cpu_seconds(pool.root.parent) - pod_cpu
        subtree_elapsed = cpu_seconds(pool.root) - subtree_cpu

    for name, begin, end, rate in phases:
        results = [result for phase, result in records if phase == name]
        inventory = [state for elapsed, state in samples if begin <= elapsed < end]
        if inventory:
            print_result(
                stage="trace_phase", policy=args.policy, phase=name, offered_tps=rate,
                completed=len(results), hits=sum(hit for hit, _ in results),
                first_response=percentiles([latency for _, latency in results]),
                target_min=min(s["target"] for s in inventory),
                target_max=max(s["target"] for s in inventory),
                idle_min=min(s["idle"] for s in inventory),
                idle_max=max(s["idle"] for s in inventory),
                idle_p50=statistics.median(s["idle"] for s in inventory),
                restores_per_second=round(
                    (inventory[-1]["restores_finished"] - inventory[0]["restores_finished"]) / (end - begin), 2,
                ),
                memory_peak_mib=round(max(s["memory_mib"] for s in inventory), 2),
            )
    final = samples[-1][1]
    print_result(
        stage="trace", policy=args.policy, minimum=pool.minimum, slots=pool.capacity,
        hint_idle=args.hint_idle, hint_lead_seconds=args.hint_lead_seconds,
        completed=len(records),
        hits=sum(hit for _, (hit, _) in records),
        first_response=percentiles([latency for _, (_, latency) in records]),
        target_peak=max(state["target"] for _, state in samples),
        occupied_peak=max(state["occupied"] for _, state in samples),
        pressure_ticks=sum(state["memory_pressure"] for _, state in samples),
        memory_peak_mib=round(max(state["memory_mib"] for _, state in samples), 2),
        memory_end_mib=round(final["memory_mib"], 2), idle_end=final["idle"],
        restores_finished=final["restores_finished"] - restored_at_start, evicted=final["evicted"],
        subtree_cpu_ms_per_delivery=millis(subtree_elapsed / len(records)),
        pod_cpu_ms_per_delivery=millis(pod_elapsed / len(records)),
        leaf_cpu_ms_per_restore=millis(
            (pool.restore_cpu - restore_cpu_at_start) / max(1, final["restores_finished"] - restored_at_start),
        ),
        launch_recent=percentiles([sample.launch for sample in pool.restore_samples]),
        post_launch_ready_recent=percentiles([sample.elapsed - sample.launch for sample in pool.restore_samples]),
        wall_start=wall_start, elapsed_seconds=samples[-1][0],
    )
    if final["waiting"] or final["idle"] != final["target"] or final["restoring"] or final["retiring"]:
        raise RuntimeError(f"pool did not settle after the idle phase: {final}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--policy", choices=("fixed", "elastic"), required=True)
    parser.add_argument("--slots", type=int, default=96)
    parser.add_argument("--min-idle", type=int, default=4)
    parser.add_argument("--clients", type=int, default=24)
    parser.add_argument("--producers", type=int, default=8)
    parser.add_argument("--warm-memory-mib", type=int, default=2048)
    parser.add_argument("--start-at", type=float, default=0)
    parser.add_argument("--hint-idle", type=int, default=0)
    parser.add_argument("--hint-lead-seconds", type=float, default=1.5)
    args = parser.parse_args()
    if min(args.slots, args.min_idle, args.clients, args.producers, args.warm_memory_mib) < 1:
        parser.error("counts and warm memory must be positive")
    if args.min_idle > args.slots:
        parser.error("--min-idle must be <= --slots")
    if not 0 <= args.hint_idle <= args.slots or args.hint_lead_seconds < 0:
        parser.error("hint inventory must fit in the pool and hint lead must be nonnegative")
    if args.hint_idle and args.policy != "elastic":
        parser.error("hint inventory requires the elastic policy")
    pod = Path("/hostcg/kubepods/burstable") / ("pod" + os.environ["POD_UID"])
    with tempfile.TemporaryDirectory(prefix="swe-staged-") as directory:
        fixture = CheckpointFixture(Path(directory))
        expected = build_template(fixture)
        runtime = SnapshotRuntime(
            fixture, expected, bridge=True, launcher=os.environ["BENCH_CLONE_LAUNCHER"],
        )
        with cgroup_slots(pod / f"bench-swe-{uuid4().hex[:12]}", args.slots) as slots:
            pool = ElasticPool(
                runtime, slots, minimum=args.min_idle, producers=args.producers,
                memory_budget=args.warm_memory_mib * MIB, fixed=args.policy == "fixed",
            )
            drive(pool, args)


if __name__ == "__main__":
    main()
