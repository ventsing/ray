"""Compare Kata Pod creation and warm checkout with the same guest command."""

import argparse
import json
import logging
import math
import statistics
import time
from collections import defaultdict

from ray.experimental.sandbox import SandboxError, SandboxPool


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--namespace", default="default")
    parser.add_argument("--runtime-class", default="kata")
    parser.add_argument("--image", default="ubuntu:24.04")
    parser.add_argument("--cpu", type=float, default=1)
    parser.add_argument("--memory", default="256Mi")
    parser.add_argument("--samples", type=int, default=10)
    parser.add_argument("--timeout", type=float, default=90)
    parser.add_argument("--debug", action="store_true")
    args = parser.parse_args()
    if args.samples <= 0:
        parser.error("--samples must be positive")
    if args.debug:
        backend_logger = logging.getLogger("ray.experimental.sandbox.backend.kata")
        backend_logger.addHandler(logging.StreamHandler())
        backend_logger.setLevel(logging.DEBUG)
        backend_logger.propagate = False
    pool = SandboxPool(
        cpu_budget=args.cpu,
        memory_budget=args.memory,
        cpu_pressure_path="/proc/pressure/cpu",
        backend="kata",
        kubernetes_namespace=args.namespace,
        kubernetes_runtime_class=args.runtime_class,
    )
    spec = dict(
        cpu=args.cpu, memory=args.memory, network="public", timeout_seconds=args.timeout
    )
    samples = defaultdict(list)
    try:
        for _ in range(args.samples):
            for path in ("cold_pod", "warm_checkout"):
                prepared = None
                if path == "warm_checkout":
                    start = time.perf_counter()
                    prepared = pool.prewarm(args.image, **spec)
                    samples["prepare_warm_ms"].append((time.perf_counter() - start) * 1000)
                start = time.perf_counter()
                sid = pool.create(args.image, **spec)
                if prepared is not None and sid != prepared:
                    path = "warm_miss_cold_fallback"
                try:
                    ready = time.perf_counter()
                    result = pool.exec(sid, ["/bin/sh", "-c", "printf kata-ready"], timeout=10)
                    guest = time.perf_counter()
                    if result.exit_code or result.stdout != "kata-ready":
                        raise RuntimeError(f"Guest readiness check failed: {result!r}")
                    samples[f"{path}_ready_ms"].append((ready - start) * 1000)
                    samples[f"{path}_first_guest_response_ms"].append((guest - start) * 1000)
                finally:
                    pool.delete(sid)
    except SandboxError as exc:
        parser.exit(1, f"Kata benchmark stopped: {exc}\n")
    finally:
        pool.drain_warm()
    print(json.dumps({
        key: {
            "n": len(values),
            "p50": round(statistics.median(values), 2),
            "p95": round(sorted(values)[math.ceil(0.95 * len(values)) - 1], 2),
        }
        for key, values in samples.items()
    }, indent=2))


if __name__ == "__main__":
    main()
