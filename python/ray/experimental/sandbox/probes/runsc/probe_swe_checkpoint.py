"""Compare fresh boot and gVisor restore to first response on a cached SWE-bench image."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
import json
import math
import os
import select
import socket
import statistics
import subprocess
import tempfile
from threading import Lock
import time

from ray.experimental.sandbox.image_manager import ImageManager


APP = """
import django
import socket
import subprocess

commit = subprocess.check_output(["/usr/bin/git", "rev-parse", "HEAD"], text=True).strip()
requests = 0
with socket.socket() as server:
    server.bind(("127.0.0.1", 8033))
    server.listen()
    while True:
        with server.accept()[0] as connection:
            with connection.makefile("rb") as request:
                token = request.readline(128).decode().strip()
            requests += 1
            connection.sendall(f"{commit} {django.get_version()} {requests} {token}\\n".encode())
"""

APP_WITH_STDIO = """
import django
import select
import socket
import subprocess
import sys

commit = subprocess.check_output(["/usr/bin/git", "rev-parse", "HEAD"], text=True).strip()
requests = 0

def reply(token):
    global requests
    requests += 1
    return f"{commit} {django.get_version()} {requests} {token}\\n"

with socket.socket() as server:
    server.bind(("127.0.0.1", 8033))
    server.listen()
    readers = [server, sys.stdin]
    while True:
        ready, _, _ = select.select(readers, [], [])
        for source in ready:
            if source is sys.stdin:
                token = sys.stdin.readline(128)
                if token:
                    print(reply(token.strip()), end="", flush=True)
                else:
                    readers.remove(sys.stdin)
            else:
                with server.accept()[0] as connection:
                    with connection.makefile("rb") as request:
                        token = request.readline(128).decode().strip()
                    connection.sendall(reply(token).encode())
"""


class StdioBridge:
    """One private host/guest pipe pair for the restored application's control channel."""

    def __init__(self):
        with ExitStack() as files:
            guest_read, host_write = os.pipe()
            self.stdin = files.enter_context(os.fdopen(guest_read, "rb"))
            self._send = files.enter_context(os.fdopen(host_write, "w"))
            host_read, guest_write = os.pipe()
            self._receive = files.enter_context(os.fdopen(host_read, "rb", buffering=0))
            self.stdout = files.enter_context(os.fdopen(guest_write, "wb"))
            self._files = files.pop_all()

    def release_guest_ends(self):
        self.stdin.close()
        self.stdout.close()

    def send(self, token):
        self._send.write(token + "\n")
        self._send.flush()

    def receive(self, token):
        deadline = time.monotonic() + 5
        line = bytearray()
        while b"\n" not in line and len(line) < 256:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([self._receive], [], [], remaining)[0]:
                raise TimeoutError("timed out waiting for guest stdio")
            chunk = self._receive.read(256 - len(line))
            if not chunk:
                raise RuntimeError("guest stdio closed before responding")
            line.extend(chunk)
        if not line.endswith(b"\n"):
            raise RuntimeError("guest stdio response exceeded 256 bytes")
        return CheckpointFixture.parse_response(line.decode("ascii"), token)

    def response(self, token):
        self.send(token)
        return self.receive(token)

    def finish(self):
        self._files.close()

    close = finish


GUEST_CLIENT = r"""
request() {
    for ((attempt=0; attempt<500; attempt++)); do
        if { exec 3<>/dev/tcp/127.0.0.1/8033; } 2>/dev/null; then
            printf '%s\n' "$1" >&3
            IFS= read -r -t 5 response <&3 || return 1
            exec 3>&-
            printf '%s\n' "$response"
            return
        fi
        sleep 0.01
    done
    return 1
}
"""
FIRST_RESPONSE = GUEST_CLIENT + 'request "$1"'


def run_with_pidfd(command, environment, output, timeout, *, stdin=None, stdout=None):
    with subprocess.Popen(command, env=environment, stdin=stdin,
                          stdout=output if stdout is None else stdout, stderr=output) as process:
        try:
            pidfd = os.pidfd_open(process.pid)
            try:
                poller = select.poll()
                poller.register(pidfd, select.POLLIN)
                events = poller.poll(round(timeout * 1000))
                if not events:
                    raise subprocess.TimeoutExpired(command, timeout)
                _, event = events[0]
                if not event & (select.POLLIN | select.POLLHUP):
                    raise OSError(f"unexpected pidfd event {event}")
            finally:
                os.close(pidfd)
            return process.wait()
        except BaseException:
            process.kill()
            raise


class LeaseWorkspace:
    """Open one authorized directory beneath the executor's workspace root."""

    def __init__(self, root):
        if not Path(root).is_absolute():
            raise ValueError("workspace root must be absolute")
        self.root = os.open(root, os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW)

    def close(self):
        os.close(self.root)

    def open_directory(self, relative_path):
        if not isinstance(relative_path, str):
            raise ValueError("workspace must be a relative directory")
        parts = relative_path.split("/")
        if any(part in ("", ".", "..") or "\x00" in part for part in parts):
            raise ValueError("workspace must identify a directory beneath the workspace root")
        directory = os.dup(self.root)
        try:
            for part in parts:
                child = os.open(part, os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
                os.close(directory)
                directory = child
        except BaseException:
            os.close(directory)
            raise
        return directory

    def mount(self, fixture, prepared, relative_path):
        directory = self.open_directory(relative_path)
        process = None
        try:
            gofer, sentry = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
            with gofer, sentry:
                command = [
                    *fixture.base, "gofer", f"--workspace-dir-fd={directory}",
                    f"--io-fds={gofer.fileno()}", prepared.sandbox_id,
                ]
                process = subprocess.Popen(
                    prepared.group.wrap(command), env=fixture.environment,
                    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                    pass_fds=(directory, gofer.fileno()),
                )
                gofer.close()
                result = subprocess.run(
                    [*fixture.base, "workspace-mount", f"--socket-fd={sentry.fileno()}", prepared.sandbox_id],
                    env=fixture.environment, pass_fds=(sentry.fileno(),),
                    capture_output=True, text=True, timeout=15,
                )
                if result.returncode:
                    raise RuntimeError(f"workspace mount failed: {result.stderr.strip()}")
            return process
        except BaseException:
            if process is not None:
                stop_workspace_gofer(process)
            raise
        finally:
            os.close(directory)


def stop_workspace_gofer(process):
    try:
        process.wait(timeout=2)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


class RestoreController:
    """A node-local runsc process for restoring already-created benchmark sandboxes."""

    def __init__(self, fixture):
        self.fixture = fixture
        self.process = None
        self.lock = Lock()

    def __enter__(self):
        with (self.fixture.workdir / "restore-controller.log").open("a") as output:
            self.process = subprocess.Popen(
                [*self.fixture.base, "restore", "--detach", "--background=true", "--probe-restore-stdio",
                 "--image-path", str(self.fixture.checkpoint)],
                env=self.fixture.environment, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=output, text=True,
            )
        return self

    def restore(self, sandbox_id):
        with self.lock:
            self.process.stdin.write(sandbox_id + "\n")
            self.process.stdin.flush()
            if not select.select([self.process.stdout], [], [], 40)[0]:
                raise TimeoutError("timed out waiting for the restore controller")
            response = self.process.stdout.readline()
            if not response:
                raise RuntimeError("restore controller exited without returning a result")
        result = json.loads(response)
        if result.get("id") != sandbox_id or result.get("error") or not result.get("pid"):
            raise RuntimeError(f"restore controller rejected {sandbox_id}: {result}")
        return result["pid"]

    def __exit__(self, *_):
        with self.process:
            try:
                self.process.stdin.close()
                self.process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()


class CheckpointFixture:
    def __init__(self, workdir, *, image=None, image_cache=None, app=APP, state_engine=None,
                 readiness=None, runsc="runsc", cache_bundle_spec=False):
        self.workdir = workdir
        self.readiness = readiness
        self.cache_bundle_spec = cache_bundle_spec
        self.bundle_config = None
        self.app = APP_WITH_STDIO if readiness else app
        self.image = image if image is not None else os.environ["BENCH_IMAGE_REF"]
        self.manager = ImageManager(
            images_dir=image_cache if image_cache is not None else os.environ["BENCH_IMAGE_CACHE"],
        )
        if not self.manager.is_image_extracted(self.image):
            raise RuntimeError("image must be cached")
        self.overlay = os.environ.get("BENCH_OVERLAY", "memory")
        self.state_engine = state_engine or os.environ.get("BENCH_STATE_ENGINE", "wire")
        self.base = [
            runsc, "--log", str(workdir / "runsc.log"), "--root", str(workdir / "runsc"),
            "--ignore-cgroups", "--network=none",
        ]
        self.checkpoint = workdir / "checkpoint"
        self.environment = {**os.environ, "GOMAXPROCS": os.environ.get("BENCH_RUNSC_MAXPROCS", "2")}

    def run(self, *args, check=True):
        return subprocess.run(
            [*self.base, *args], env=self.environment, check=check, text=True,
            capture_output=True, timeout=40,
        )

    def profile_delete(self, sandbox_id, directory):
        timing = directory / "delete.cpu"
        # Bash reports CPU for the child process that it waits for, including
        # children reaped by that process. The command's stderr stays separate.
        script = 'file=$1; shift; TIMEFORMAT="%3U %3S"; { time "$@" 2>&3; } 3>&2 2>"$file"'
        subprocess.run(
            ["/bin/bash", "-c", script, "profile-delete", str(timing),
             *self.base, "delete", "--force", sandbox_id],
            env={**self.environment, "LC_ALL": "C"}, check=True, capture_output=True, timeout=40,
        )
        return sum(map(float, timing.read_text().split()))

    def bundle(self, sandbox_id):
        directory = self.workdir / sandbox_id
        root = directory / "rootfs"
        root.mkdir(parents=True)
        config = self.bundle_config
        if config is None:
            spec = self.manager.create_oci_spec(self.image, container_cwd="/testbed", root_path=str(root))
            spec["annotations"]["dev.gvisor.spec.rootfs.overlay"] = self.overlay
            spec["process"]["args"] = ["/opt/miniconda3/envs/testbed/bin/python", "-c", self.app]
            if self.cache_bundle_spec:
                # runsc resolves root.path relative to each instance's private bundle.
                spec["root"]["path"] = root.name
            config = json.dumps(spec)
            if self.cache_bundle_spec:
                self.bundle_config = config
        (directory / "config.json").write_text(config)
        return directory

    def response(self, sandbox_id, token="probe"):
        result = self.run(
            "exec", sandbox_id, "/bin/bash", "-ec", FIRST_RESPONSE, "probe", token,
        ).stdout.strip()
        return self.parse_response(result, token)

    @staticmethod
    def parse_response(result, token):
        commit, version, requests, echoed = result.split()
        if echoed != token or len(commit) != 40 or any(char not in "0123456789abcdef" for char in commit):
            raise RuntimeError(f"invalid application response: {result!r}")
        return (commit, version), int(requests)

    def launch(self, mode, sandbox_id, directory, group=None, launcher=None, *,
               checkpoint_path=None, diagnostic=None, debug_restore=False, wait_via_pidfd=False,
               stdio=None):
        pid_file = directory / "sentry.pid"
        if mode == "fresh":
            command = ["run", "--detach"]
        elif mode == "create":
            command = ["create"]
        else:
            command = [
                "restore", "--detach", f"--background={str(mode == 'background').lower()}",
                "--image-path", str(checkpoint_path if checkpoint_path is not None else self.checkpoint),
            ]
        debug = ["--debug", "--debug-log-format=json", "--debug-command=restore,boot",
                 "--debug-log", str(directory / "%COMMAND%.debug.json")] if debug_restore else []
        command = [*self.base, *debug, *command, "--bundle", str(directory), "--pid-file", str(pid_file), sandbox_id]
        if group is not None:
            command = group.wrap(command) if launcher is None else [launcher, str(group.path), *command]
        # Detached Sentry keeps the application's standard streams open.
        environment = self.environment
        if diagnostic is not None:
            if not launcher or group is None:
                raise ValueError("launcher timings require a cgroup launcher")
            environment = {**environment, "BENCH_CLONE_TIMING_PATH": str(directory / "launcher.timings")}
        with (directory / "application.log").open("a") as output:
            if diagnostic is not None:
                diagnostic["spawn"] = time.monotonic_ns()
            stdin = None if stdio is None else stdio.stdin
            stdout = None if stdio is None else stdio.stdout
            if wait_via_pidfd:
                returncode = run_with_pidfd(command, environment, output, timeout=40, stdin=stdin, stdout=stdout)
            else:
                returncode = subprocess.run(
                    command, env=environment, stdin=stdin, stdout=output if stdout is None else stdout,
                    stderr=output, timeout=40,
                ).returncode
        if returncode:
            raise RuntimeError((directory / "application.log").read_text())
        if diagnostic is not None:
            diagnostic["pid_read_begin"] = time.monotonic_ns()
        pid = int(pid_file.read_text())
        if diagnostic is not None:
            diagnostic["pid_read_end"] = time.monotonic_ns()
        return pid

    def build_template(self):
        start = time.perf_counter()
        template_dir = self.bundle("template")
        stdio = StdioBridge() if self.readiness else None
        try:
            pid = self.launch("fresh", "template", template_dir, stdio=stdio)
            expected_environment = [
                s.encode("ascii") for probe, s in (
                    ("RUNSC_PROBE_SENTRY_MAXPROCS", "GOMAXPROCS=1"),
                    ("RUNSC_PROBE_WARM_GRAPH_SCHEMA", "RUNSC_PROBE_WARM_GRAPH_SCHEMA=1"),
                ) if self.environment.get(probe) == "1"
            ]
            if expected_environment:
                sentry_environment = (Path("/proc") / str(pid) / "environ").read_bytes().split(b"\x00")
                if any(setting not in sentry_environment for setting in expected_environment):
                    raise RuntimeError("runsc did not apply the requested Sentry probe settings")
            if stdio:
                stdio.release_guest_ends()
            expected, count = self.response("template")
            if count != 1:
                raise RuntimeError("unexpected template request count")
            saving = time.perf_counter()
            self.run(
                "checkpoint", "--compression=none", f"--state-engine={self.state_engine}",
                "--image-path", str(self.checkpoint), "template",
            )
            end = time.perf_counter()
            print(json.dumps({
                "template_response": expected,
                "template_build_ms": round((end - start) * 1000, 2),
                "checkpoint_ms": round((end - saving) * 1000, 2),
                "state_files_bytes": {
                    file.name: file.stat().st_size
                    for file in self.checkpoint.iterdir() if file.is_file()
                },
                "overlay": self.overlay,
                "state_engine": self.state_engine,
            }), flush=True)
            return expected
        finally:
            try:
                self.run("delete", "--force", "template", check=False)
            finally:
                if stdio:
                    stdio.close()


def probe(workdir):
    parallelism = int(os.environ.get("BENCH_PARALLELISM", "8"))
    iterations = int(os.environ.get("BENCH_ITERATIONS", "120"))
    if min(parallelism, iterations) < 1:
        raise ValueError("BENCH_PARALLELISM and BENCH_ITERATIONS must be positive")
    fixture = CheckpointFixture(workdir)
    expected = fixture.build_template()
    clone_dirs = {name: fixture.bundle(name) for name in ("clone-a", "clone-b")}
    try:
        for name, directory in clone_dirs.items():
            fixture.launch("background", name, directory)
            assert fixture.response(name) == (expected, 2)
        assert fixture.response("clone-a") == (expected, 3)
        assert fixture.response("clone-b") == (expected, 3)
        fixture.run("exec", "clone-a", "/bin/sh", "-ec", "touch /testbed/.criu-probe-private")
        fixture.run("exec", "clone-b", "/bin/sh", "-ec", "test ! -e /testbed/.criu-probe-private")
        print(json.dumps({"two_clone_write_isolation": True, "two_clone_memory_isolation": True}), flush=True)
    finally:
        for name in clone_dirs:
            fixture.run("delete", "--force", name, check=False)

    for concurrency in sorted({1, parallelism}):
        for mode in ("fresh", "foreground", "background"):
            def trial(index):
                sandbox_id = f"trial-{mode}-{concurrency}-{index}-end"
                start = time.perf_counter()
                try:
                    directory = fixture.bundle(sandbox_id)
                    fixture.launch(mode, sandbox_id, directory)
                    started = time.perf_counter()
                    assert fixture.response(sandbox_id) == (expected, 1 if mode == "fresh" else 2)
                    ready = time.perf_counter()
                except BaseException:
                    fixture.run("delete", "--force", sandbox_id, check=False)
                    raise
                fixture.run("delete", "--force", sandbox_id)
                return (started - start) * 1000, (ready - start) * 1000

            start = time.perf_counter()
            with ThreadPoolExecutor(max_workers=concurrency) as pool:
                timings = list(pool.map(trial, range(iterations)))
            elapsed = time.perf_counter() - start
            started, ready = map(sorted, zip(*timings))
            p99 = math.ceil(iterations * 0.99) - 1
            print(json.dumps({
                "mode": mode, "concurrency": concurrency, "samples": iterations,
                "launch_p50_ms": round(statistics.median(started), 2),
                "first_response_p50_ms": round(statistics.median(ready), 2),
                "first_response_p99_ms": round(ready[p99], 2),
                "cycles_per_sec_with_delete": round(iterations / elapsed, 2),
            }), flush=True)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="swe-cr-") as directory:
        try:
            probe(Path(directory))
        except subprocess.CalledProcessError as error:
            logfile = Path(directory) / "runsc.log"
            if logfile.exists():
                print(logfile.read_text()[-4000:], flush=True)
            raise RuntimeError(f"{error}: {error.stderr.strip()}") from error
