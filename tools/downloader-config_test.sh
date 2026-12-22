#!/usr/bin/env bash
# Exercise bazel/downloader.cfg through Bazel's own downloader against local stand-ins for the two hosts.
set -euo pipefail

script_dir=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$script_dir/.." && pwd)
scratch=$(mktemp -d)
[[ -z ${KEEP_SCRATCH-} ]] || echo "scratch: $scratch" >&2
servers=()
# shellcheck disable=SC2329 # called through the EXIT trap
cleanup() {
  for pid in "${servers[@]}"; do kill "$pid" 2>/dev/null || :; done
  (cd "$scratch/workspace" 2>/dev/null && bazel --output_base="$scratch/base" shutdown >/dev/null 2>&1) || :
  [[ -n ${KEEP_SCRATCH-} ]] || rm -rf -- "$scratch"
}
trap cleanup EXIT
cases=0
failures=0

check() {
  local description=$1
  shift
  cases=$((cases + 1))
  if ! "$@"; then
    echo "FAIL: $description" >&2
    failures=$((failures + 1))
  fi
}

# A host that serves the files under its directory with the given status for paths it lacks, and logs every
# path asked. Its port lands in $<name>_port; it is not run in a substitution, which its output would hold open.
serve() {
  local name=$1 missing=$2
  mkdir -p "$scratch/$name/download/9.9.9"
  python3 -I - "$scratch/$name" "$missing" "$scratch/$name.log" "$scratch/$name.port" >/dev/null 2>&1 <<'PY' &
import http.server, os, sys
root, missing, log, portfile = sys.argv[1:]
class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        with open(log, "a") as out:
            out.write(self.path + "\n")
        path = os.path.join(root, self.path.lstrip("/"))
        if os.path.isfile(path):
            data = open(path, "rb").read()
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        else:
            self.send_response(int(missing))
            self.send_header("Content-Length", "0")
            self.end_headers()
    def log_message(self, *args):
        pass
server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
with open(portfile, "w") as out:
    out.write(str(server.server_address[1]))
server.serve_forever()
PY
  servers+=("$!")
  for _ in $(seq 200); do [[ -s $scratch/$name.port ]] && break; sleep 0.05; done
  [[ -s $scratch/$name.port ]] || { echo "the $name stand-in did not start" >&2; exit 1; }
  : >"$scratch/$name.log"
  printf -v "${name}_port" '%s' "$(<"$scratch/$name.port")"
}

mirror_port='' origin_port=''
serve mirror 404
serve origin 404
printf 'the genuine archive\n' >"$scratch/origin/download/9.9.9/zig.tar"
printf 'a tampered archive\n' >"$scratch/mirror/download/9.9.9/zig.tar"
genuine=$(sha256sum "$scratch/origin/download/9.9.9/zig.tar" | cut -d' ' -f1)
# The mirror's path keeps the origin's host as its first segment, as mirror.bazel.build does.
mkdir -p "$scratch/mirror/ziglang.org"
ln -s ../download "$scratch/mirror/ziglang.org/download"

# The shipped rules with each host replaced by a local one; patterns and order are the shipped ones.
sed -e "s|mirror.bazel.build/|127.0.0.1:$mirror_port/|" \
  -e "s|^\(rewrite ziglang.org/download/(.\*) \)ziglang.org/|\1http://127.0.0.1:$origin_port/|" \
  -e "s|^\(rewrite ziglang.org/download/(.\*) \)127.0.0.1:$mirror_port/|\1http://127.0.0.1:$mirror_port/|" \
  "$repo/bazel/downloader.cfg" >"$scratch/downloader.cfg"

# The Bazel the repository pins, whatever directory the probe runs in. A WORKSPACE keeps the probe off
# the module registry, which would need the network.
export USE_BAZEL_VERSION
USE_BAZEL_VERSION=$(<"$repo/.bazelversion")
mkdir -p "$scratch/workspace"
{
  for repository in both_hosts mirror_has_it tampered cached; do
    printf 'filegroup(name = "%s", srcs = ["@%s//file"])\n' "$repository" "$repository"
  done
} >"$scratch/workspace/BUILD.bazel"
{
  printf 'load("@bazel_tools//tools/build_defs/repo:http.bzl", "http_file")\n'
  for repository in both_hosts mirror_has_it tampered cached; do
    printf 'http_file(name = "%s", urls = ["https://ziglang.org/download/9.9.9/zig.tar"], sha256 = "%s")\n' \
      "$repository" "$genuine"
  done
} >"$scratch/workspace/WORKSPACE"
# shellcheck disable=SC2329 # called through check
bazel_fetch() { # repository, repository cache
  (cd "$scratch/workspace" && bazel --output_base="$scratch/base" --bazelrc=/dev/null fetch \
    --noenable_bzlmod --enable_workspace --downloader_config="$scratch/downloader.cfg" \
    --repository_cache="$scratch/$2" "//:$1" >"$scratch/fetch.log" 2>&1)
}
requests() { wc -l <"$scratch/$1.log" | tr -d ' '; }
reset_logs() { : >"$scratch/mirror.log"; : >"$scratch/origin.log"; }

# The mirror lacks the file: the origin serves it, and Bazel asked the mirror first.
rm -f "$scratch/mirror/download/9.9.9/zig.tar"
reset_logs
check 'a fetch succeeds when the mirror lacks the archive' bazel_fetch both_hosts cache-1
check 'the mirror was asked first' test "$(head -n1 "$scratch/mirror.log")" = /ziglang.org/download/9.9.9/zig.tar
check 'the origin served the archive the mirror lacked' test "$(requests origin)" = 1

# The mirror has the genuine archive: the origin is never asked.
cp "$scratch/origin/download/9.9.9/zig.tar" "$scratch/mirror/download/9.9.9/zig.tar"
reset_logs
check 'a fetch succeeds from a mirror that has the archive' bazel_fetch mirror_has_it cache-2
check 'the origin was not asked' test "$(requests origin)" = 0

# A mirror serving other bytes cannot change the toolchain: the pinned digest rejects them, and the origin serves.
printf 'a tampered archive\n' >"$scratch/mirror/download/9.9.9/zig.tar"
reset_logs
check 'a tampered mirror does not break the fetch' bazel_fetch tampered cache-3
check 'the digest rejected the tampered bytes and the origin was asked' test "$(requests origin)" = 1

# An archive already in the repository cache needs neither host.
reset_logs
check 'a cached archive is fetched without either host' bazel_fetch cached cache-3
check 'neither host was asked for the cached archive' test "$(requests mirror)$(requests origin)" = 00

printf '%d cases, %d failures\n' "$cases" "$failures"
exit "$((failures > 0))"
