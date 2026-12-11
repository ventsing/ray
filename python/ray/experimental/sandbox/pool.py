import math
import threading
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple, Union

from ray.experimental.sandbox.backend.base import ExecResult
from ray.experimental.sandbox.config import parse_memory_bytes
from ray.experimental.sandbox.exceptions import (
    SandboxCreationError,
    SandboxNotFoundError,
)
from ray.experimental.sandbox.runtime import SandboxRuntime
from ray.util.annotations import PublicAPI


@PublicAPI(stability="alpha")
class SandboxPool:
    """Manage multiple local sandboxes with pressure-aware CPU admission.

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

        self._cpu_budget = cpu_budget
        self._memory_budget = memory_bytes
        self._cpu_pressure_path = Path(cpu_pressure_path)
        self._cpu_overcommit_ratio = cpu_overcommit_ratio
        self._cpu_pressure_threshold = cpu_pressure_threshold
        self._runtime = SandboxRuntime(early_ready=early_ready)
        self._lock = threading.Lock()
        self._allocations: Dict[object, Tuple[float, int]] = {}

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
    ) -> str:
        """Start a rootless, offline sandbox under the pool's budgets.

        Args:
            image: Container image for the sandbox environment.
            cpu: Positive hard CPU limit in cores.
            memory: Positive hard memory limit in bytes or a size string.
            workdir: Working directory inside the sandbox.
            timeout_seconds: Timeout for sandbox creation in seconds.

        Returns:
            The sandbox instance ID.

        Raises:
            ValueError: If a sandbox limit is invalid.
            SandboxCreationError: If capacity is unavailable or creation fails.
        """
        if not math.isfinite(cpu) or cpu <= 0:
            raise ValueError("cpu must be finite and positive")
        memory_bytes = parse_memory_bytes(memory)
        if not memory_bytes or memory_bytes < 0:
            raise ValueError("memory must be positive")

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
            )
        except BaseException:
            with self._lock:
                del self._allocations[pending]
            raise
        with self._lock:
            self._allocations[instance_id] = self._allocations.pop(pending)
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
            if instance_id not in self._allocations:
                raise SandboxNotFoundError(instance_id)
        return self._runtime.exec(instance_id, command, timeout=timeout, **kwargs)

    def delete(self, instance_id: str) -> None:
        """Delete a sandbox and release its admission budget.

        Args:
            instance_id: Sandbox ID returned by :meth:`create`.
        """
        with self._lock:
            if instance_id in self._allocations:
                self._runtime.delete(instance_id)
                del self._allocations[instance_id]
