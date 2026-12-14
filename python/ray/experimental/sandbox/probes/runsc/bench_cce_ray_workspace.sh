#!/usr/bin/env bash
# Verify a writable workspace in an isolated CCE Ray runtime.
set -euo pipefail
if (( $# != 4 )); then
    printf 'Usage: %s KUBECONFIG POD RELEASE_TAR_GZ IMAGE_CACHE\n' "$0" >&2
    exit 2
fi
kubeconfig=$1
pod=$2
archive=$3
cache=$4
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
test -r "$archive"

k() { kubectl --kubeconfig "$kubeconfig" --request-timeout=200s "$@"; }
remote=$(k exec "$pod" -- mktemp -d /tmp/swe-workspace.XXXXXXXX)
[[ "$remote" =~ ^/tmp/swe-workspace\.[a-zA-Z0-9]+$ ]]
build=
cleanup() {
    if [[ -n "$build" ]]; then
        rm -f -- "$build/clone_into_cgroup"
        rmdir -- "$build"
    fi
    k exec "$pod" -- /bin/bash -ec '[[ "$(realpath -- "$1")" == "$1" && "$1" =~ ^/tmp/swe-workspace\.[a-zA-Z0-9]+$ ]]; rm -rf -- "$1"' bash "$remote"
}
trap cleanup EXIT
build=$(mktemp -d)
"${CC:-cc}" -O2 -static -Wall -Wextra -Werror "$here/clone_into_cgroup.c" -o "$build/clone_into_cgroup"
sha=$(sha256sum "$archive" | cut -d' ' -f1)
k exec -i "$pod" -- sh -ec 'cat >"$1/runtime.tar.gz"; printf "%s  %s\n" "$2" "$1/runtime.tar.gz" | sha256sum -c; mkdir "$1/bin"; tar -xzf "$1/runtime.tar.gz" -C "$1/bin"; rm "$1/runtime.tar.gz"' sh "$remote" "$sha" <"$archive"
tar -cf - -C "$here" probe_swe_{checkpoint,staged,elastic}.py ray_snapshot_executor.py probe_ray_lease_workspace.py     -C "$build" clone_into_cgroup | k exec -i "$pod" -- tar -xf - -C "$remote"

k exec -i "$pod" -- timeout 155 unshare --fork --net --pid --mount-proc /bin/bash -s -- "$remote" "$cache" <<'RAY_NAMESPACE'
stage=$1
cache=$2
(
    set -euo pipefail
    export PYTHONPATH=/opt/pylibs RAY_ADDRESS=10.231.218.77:6379 RAY_USAGE_STATS_ENABLED=0
    export RAY_TMPDIR="$stage/temp" RAY_enable_metrics_collection=0 PATH="$stage/bin:$PATH"
    export BENCH_IMAGE_REF=swebench/sweb.eval.x86_64.django_1776_django-13925:latest
    mkdir -p "$RAY_TMPDIR" "$stage/cache-root"
    /usr/bin/python3.12 - <<'PYNET'
import fcntl, socket, struct
with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as conn:
    req = struct.pack("16sh22x", b"lo", 0)
    flags = struct.unpack("16sh22x", fcntl.ioctl(conn, 0x8913, req))[1]
    fcntl.ioctl(conn, 0x8914, struct.pack("16sh22x", b"lo", flags | 1))
    addr = socket.inet_aton("10.231.218.77")
    fcntl.ioctl(conn, 0x8916, struct.pack("16sH2x4s16x", b"lo:bench", socket.AF_INET, addr))
PYNET
    mount --bind "$stage/cache-root" /tmp/ray
    /usr/bin/python3.12 -m ray.scripts.scripts start --head --node-ip-address=10.231.218.77 \
        --port=6379 --disable-usage-stats --include-dashboard=false --num-cpus=4 \
        --object-store-memory=134217728 --temp-dir "$stage/temp/ray"
    /usr/bin/python3.12 -u "$stage/probe_ray_lease_workspace.py" "$stage" "$cache"
    ps -eo state,comm | awk '$1=="Z" && ($2=="gvisor_sentry" || $2=="runsc-fd-parkin" || $2=="runsc"){found=1} END {exit found}'
) &
work=$!
trap 'kill "$work" 2>/dev/null || true; exit 143' TERM INT
wait "$work"
RAY_NAMESPACE
