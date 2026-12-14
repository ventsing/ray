"""Exercise writable lease workspaces on a running node-local Ray snapshot pool."""

import argparse
import os
from pathlib import Path
import subprocess
from uuid import uuid4

import ray

from probe_swe_staged import MIB, print_result
from ray_snapshot_executor import RaySnapshotExecutor


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", type=Path)
    parser.add_argument("image_cache")
    args = parser.parse_args()
    root = args.stage / "workspaces"
    root.mkdir()
    outside = args.stage / "outside"
    outside.mkdir()
    (outside / "secret").write_text("outside")
    (root / "escape").symlink_to(outside, target_is_directory=True)

    ray.init(address=os.environ["RAY_ADDRESS"], logging_level="ERROR")
    actor = RaySnapshotExecutor.remote(
        uuid4().hex[:12], os.environ["BENCH_IMAGE_REF"], args.image_cache,
        (args.stage / "clone_into_cgroup").read_bytes(), 4, 2, 2, 1024 * MIB, False,
        state_engine="graph", readiness="stdio", restore_wait="pidfd", workspace_root=str(root),
    )
    try:
        ready = ray.get(actor.stats.remote(), timeout=45)
        if ready["idle"] < 2:
            raise RuntimeError("warm pool did not start")

        # These inputs are created only after the pool has live inventory.
        for name in ("alpha", "beta"):
            work = root / name
            work.mkdir()
            (work / "input").write_text(name)
            (work / "nested").mkdir()
        subprocess.run(["mount", "--bind", str(outside), str(root / "alpha" / "nested")], check=True)
        try:
            create = [
                actor.create.remote(index, 1, 256 * MIB, workspace=name)
                for index, name in enumerate(("alpha", "beta"))
            ]
            leases = ray.get(create, timeout=45)
            for name, lease in zip(("alpha", "beta"), leases):
                rc, out, err = ray.get(actor.exec_cmd.remote(
                    lease["sandbox_id"],
                    ["/bin/bash", "-ec", 'cat /workspace/input; test ! -e /workspace/nested/secret; '
                     'printf guest > /workspace/guest; mv /workspace/guest /workspace/result'],
                ), timeout=30)
                if rc or out != name or (root / name / "result").read_text() != "guest":
                    raise RuntimeError(f"workspace validation failed for {name}: {rc}, {out!r}, {err!r}")
            if not all(lease["hit"] for lease in leases):
                raise RuntimeError("workspace requests did not both consume prewarmed instances")
            ray.get(actor.delete_batch.remote([lease["sandbox_id"] for lease in leases]), timeout=30)
        finally:
            subprocess.run(["umount", str(root / "alpha" / "nested")], check=True)

        for path in ("../outside", "/outside", "escape"):
            try:
                ray.get(actor.create.remote(1, 1, 256 * MIB, workspace=path), timeout=30)
            except ray.exceptions.RayTaskError as err:
                expected = ValueError if path != "escape" else OSError
                if not isinstance(err.as_instanceof_cause(), expected):
                    raise
            else:
                raise RuntimeError(f"workspace request unexpectedly accepted {path}")
        lease = ray.get(actor.create.remote(3, 1, 256 * MIB), timeout=30)
        rc, _, err = ray.get(actor.exec_cmd.remote(
            lease["sandbox_id"], ["/bin/bash", "-ec", "test ! -e /workspace/result"],
        ), timeout=30)
        if rc != 0:
            raise RuntimeError(f"a subsequent lease could see an old workspace: {err}")
        ray.get(actor.delete.remote(lease["sandbox_id"]), timeout=30)
        if ray.get(actor.stats.remote(), timeout=15)["leases"]:
            raise RuntimeError("workspace leases were retained")
        print_result(stage="workspace_validated", writable=2, rejected_paths=3, nested_mount_hidden=True)
    finally:
        ray.get(actor.close.remote(), timeout=45)
        ray.shutdown()


if __name__ == "__main__":
    main()
