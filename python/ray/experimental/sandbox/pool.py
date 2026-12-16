import math
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple, Union

from ray.experimental.sandbox.backend.base import ExecResult, SandboxStatus
from ray.experimental.sandbox.config import parse_memory_bytes
from ray.experimental.sandbox.exceptions import (
    SandboxCreationError,
    SandboxNotFoundError,
)
from ray.experimental.sandbox.runtime import SandboxRuntime
from ray.util.annotations import PublicAPI


_WarmSpec = Tuple[str, float, int, Optional[str], str]


@PublicAPI(stability="alpha")
class SandboxPool:
    """Manage multiple sandboxes with CPU and memory admission budgets.

    Run one pool as a Ray actor per executor cgroup. The pool admits sandboxes
    above its CPU budget while the enclosing cgroup reports low CPU pressure.
    Sandboxes keep their individual CPU and memory limits for their lifetime.
    Delete a sandbox to release its admission budget, including after a failed
    command or an out-of-memory exit.

    Args:
        cpu_budget: CPU cores available to sandboxes under normal admission.
            Leave headroom in the enclosing cgroup for the executor.
        memory_budget: Total sandbox memory budget in bytes or a size string
            such as "8Gi". Leave headroom for the executor.
        cpu_pressure_path: Path to the enclosing executor's cgroup v2
            `cpu.pressure` file. The pool reads it on burst admissions.
        cpu_overcommit_ratio: Multiplier for the CPU budget under low
            pressure. Must be at least 1.
        cpu_pressure_threshold: CPU pressure percentage at which the pool
            stops burst admissions. Uses the PSI `some avg10` value.
        early_ready: Enable early-ready startup for gVisor.
        backend: Sandbox backend, "gvisor" or "kata". Kata uses a fixed CPU
            admission budget because the Kubernetes scheduler places its Pods.
        kubernetes_namespace: Namespace for Kata Pods.
        kubernetes_runtime_class: Kata RuntimeClass name, such as "kata-fc".
    """

    def __init__(
        self,
        *,
        cpu_budget: float,
        memory_budget: Union[str, int],
        cpu_pressure_path: str,
        cpu_overcommit_ratio: float = 2.0,
        cpu_pressure_threshold: float = 10.0,
        early_ready: bool = False,
        backend: str = "gvisor",
        kubernetes_namespace: str = "default",
        kubernetes_runtime_class: str = "kata",
    ) -> None:
        if not math.isfinite(cpu_budget) or cpu_budget <= 0:
            raise ValueError("cpu_budget must be finite and positive")
        memory_bytes = parse_memory_bytes(memory_budget)
        if not memory_bytes or memory_bytes < 0:
            raise ValueError("memory_budget must be positive")
        if not math.isfinite(cpu_overcommit_ratio) or cpu_overcommit_ratio < 1:
            raise ValueError("cpu_overcommit_ratio must be finite and at least 1")
        if not math.isfinite(cpu_budget * cpu_overcommit_ratio):
            raise ValueError("The overcommitted CPU budget must be finite")
        if not 0 < cpu_pressure_threshold <= 100:
            raise ValueError("cpu_pressure_threshold must be in (0, 100]")

        self._backend = backend
        self._cpu_budget = cpu_budget
        self._memory_budget = memory_bytes
        self._cpu_pressure_path = Path(cpu_pressure_path)
        self._cpu_overcommit_ratio = 1.0 if backend == "kata" else cpu_overcommit_ratio
        self._cpu_pressure_threshold = cpu_pressure_threshold
        runtime_options = {}
        if early_ready:
            runtime_options["early_ready"] = True
        if backend != "gvisor":
            runtime_options.update(
                backend=backend,
                kubernetes_namespace=kubernetes_namespace,
                kubernetes_runtime_class=kubernetes_runtime_class,
            )
        self._runtime = SandboxRuntime(**runtime_options)
        self._lock = threading.Lock()
        self._allocations: Dict[object, Tuple[float, int]] = {}
        self._warm: Dict[str, _WarmSpec] = {}

    def _has_spare_cpu(self) -> bool:
        try:
            for line in self._cpu_pressure_path.read_text().splitlines():
                kind, *values = line.split()
                if kind == "some":
                    metrics = dict(value.split("=", 1) for value in values)
                    pressure = float(metrics["avg10"])
                    return 0 <= pressure < self._cpu_pressure_threshold
        except (OSError, ValueError, KeyError):
            pass
        return False

    def create(
        self,
        image: str,
        *,
        cpu: float,
        memory: Union[str, int],
        workdir: Optional[str] = None,
        timeout_seconds: float = 30.0,
        network: str = "none",
    ) -> str:
        """Start a sandbox under the pool's budgets.

        Kata uses a matching prewarmed Pod when available.

        Args:
            image: Container image for the sandbox environment.
            cpu: Positive hard CPU limit in cores.
            memory: Positive hard memory limit in bytes or a size string.
            workdir: Working directory inside the sandbox.
            timeout_seconds: Timeout for sandbox creation in seconds.
            network: Requested network mode. Kata requires "public" and
                uses the Kubernetes Pod network.

        Returns:
            The sandbox instance ID.

        Raises:
            ValueError: If a sandbox limit is invalid.
            SandboxCreationError: If capacity is unavailable or creation fails.
        """
        spec = self._spec(image, cpu, memory, workdir, network)
        if self._backend == "kata":
            if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
                raise SandboxCreationError("Kata creation timeout must be finite and positive")
            deadline = time.monotonic() + timeout_seconds
            instance_id = self._claim_warm(spec, timeout_seconds)
            if instance_id is not None:
                return instance_id
            timeout_seconds = deadline - time.monotonic()
            if timeout_seconds <= 0:
                raise SandboxCreationError("Kata creation timed out")
        return self._create(spec, timeout_seconds)

    def prewarm(
        self,
        image: str,
        *,
        cpu: float,
        memory: Union[str, int],
        workdir: Optional[str] = None,
        timeout_seconds: float = 30.0,
        network: str = "none",
    ) -> str:
        """Prepare one new Kata Pod that can be claimed by a matching create.

        Ready Pods reserve pool capacity until claimed or drained. Each Pod
        serves one lease. Call this method again to replenish the idle pool.

        Args:
            image: Container image for the sandbox environment.
            cpu: Positive hard CPU limit in cores.
            memory: Positive hard memory limit in bytes or a size string.
            workdir: Working directory inside the sandbox.
            timeout_seconds: Timeout for creating and preparing the Pod.
            network: Explicit "public" to use the Kubernetes Pod network.

        Returns:
            The prepared Pod ID, for diagnostics. Use create to claim it.

        Raises:
            NotImplementedError: The pool is configured for another backend.
            SandboxCreationError: Capacity is unavailable or creation fails.
        """
        if self._backend != "kata":
            raise NotImplementedError("SandboxPool.prewarm is available for Kata")
        spec = self._spec(image, cpu, memory, workdir, network)
        return self._create(spec, timeout_seconds, prewarm=True)

    def drain_warm(self) -> int:
        """Delete idle prewarmed Pods and return the number deleted.

        Claimed Pods and prewarm calls still in progress are unaffected.
        """
        with self._lock:
            idle = list(self._warm)
            for instance_id in idle:
                self._runtime.delete(instance_id)
                del self._warm[instance_id]
                del self._allocations[instance_id]
            return len(idle)

    def _claim_warm(self, spec: _WarmSpec, timeout: float) -> Optional[str]:
        with self._lock:
            instance_id = next(
                (sid for sid, warm_spec in self._warm.items() if warm_spec == spec),
                None,
            )
            if instance_id is None:
                return None
            del self._warm[instance_id]

        try:
            status = self._runtime.backend.get_status(instance_id, timeout=timeout)
            if status is SandboxStatus.RUNNING:
                return instance_id
            self.delete(instance_id)
        except BaseException:
            with self._lock:
                self._warm[instance_id] = spec
            raise
        return None

    @staticmethod
    def _spec(image, cpu, memory, workdir, network) -> _WarmSpec:
        if not math.isfinite(cpu) or cpu <= 0:
            raise ValueError("cpu must be finite and positive")
        memory_bytes = parse_memory_bytes(memory)
        if not memory_bytes or memory_bytes < 0:
            raise ValueError("memory must be positive")

        return image, cpu, memory_bytes, workdir, network

    def _create(self, spec: _WarmSpec, timeout_seconds: float, *, prewarm=False) -> str:
        image, cpu, memory_bytes, workdir, network = spec
        pending = object()
        with self._lock:
            allocations = self._allocations.values()
            total_memory = sum(size for _, size in allocations) + memory_bytes
            if total_memory > self._memory_budget:
                raise SandboxCreationError("Sandbox pool memory budget exhausted")
            total_cpu = math.fsum([cpu, *(cores for cores, _ in allocations)])
            if total_cpu > self._cpu_budget and (
                total_cpu > self._cpu_budget * self._cpu_overcommit_ratio
                or not self._has_spare_cpu()
            ):
                raise SandboxCreationError(
                    "Sandbox pool CPU admission budget exhausted"
                )
            self._allocations[pending] = (cpu, memory_bytes)
        try:
            instance_id = self._runtime.create(
                image,
                cpu=cpu,
                memory=memory_bytes,
                workdir=workdir,
                timeout_seconds=timeout_seconds,
                **({"network": network} if network != "none" else {}),
            )
        except BaseException:
            with self._lock:
                del self._allocations[pending]
            raise
        with self._lock:
            self._allocations[instance_id] = self._allocations.pop(pending)
            if prewarm:
                self._warm[instance_id] = spec
        return instance_id

    def exec(
        self,
        instance_id: str,
        command: Union[str, List[str]],
        timeout: Optional[float] = None,
        **kwargs: Any,
    ) -> ExecResult:
        """Execute a command in a sandbox managed by this pool.

        Args:
            instance_id: Sandbox ID returned by :meth:`create`.
            command: Command string or argument list.
            timeout: Command execution timeout in seconds.
            **kwargs: Additional options accepted by :meth:`SandboxRuntime.exec`.

        Returns:
            The command result.
        """
        with self._lock:
            if instance_id not in self._allocations or instance_id in self._warm:
                raise SandboxNotFoundError(instance_id)
        return self._runtime.exec(instance_id, command, timeout=timeout, **kwargs)

    def delete(self, instance_id: str) -> None:
        """Delete a sandbox and release its admission budget.

        Args:
            instance_id: Sandbox ID returned by :meth:`create`.
        """
        with self._lock:
            if instance_id in self._allocations and instance_id not in self._warm:
                self._runtime.delete(instance_id)
                del self._allocations[instance_id]
