#!/bin/sh
set -eu

directory=${0%/*}
runtime="$directory/runtime"
multiarch="%{multiarch}"

# --headless does not require a display server, and --no-sandbox delegates isolation to Bazel.
# Disable background networking and updates; bypass proxies and resolve only fixture hosts.
set -- --headless --no-sandbox --disable-background-networking --disable-component-update --no-proxy-server \
  "--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE localhost, EXCLUDE 127.0.0.1" "$@"

if [ -z "$multiarch" ]; then
  # Never start Crashpad with a database in the host's Application Support directory.
  exec "$runtime/headless_shell" --disable-crashpad-for-testing "$@"
fi

# Fontconfig resolves relative directories from the symlink target, not the runfiles tree.
export XDG_DATA_HOME="$directory"
export XDG_DATA_DIRS="$directory"
export FONTCONFIG_FILE="$directory/fonts.conf"
export XDG_CACHE_HOME="${XDG_CACHE_HOME:-${TEST_TMPDIR:?}/cache}"
browser_dir="$runtime/usr/lib/chromium"
libraries="$runtime/lib/$multiarch:$runtime/usr/lib/$multiarch"
# --inhibit-cache excludes the worker's ld.so.cache; --library-path finds the declared libraries.
# Send shared memory to test scratch instead of /dev/shm. Launch subprocesses through this wrapper
# instead of using the zygote or re-executing /proc/self/exe (which points at the bundled loader).
# Recheck this flag on repin: Chromium 156's FontDataServiceLinux aborts in Skia's FontConfigInterface::countFamilies().
exec "$browser_dir/loader" --inhibit-cache \
  --library-path "$libraries:$runtime/usr/lib/$multiarch/pulseaudio:$browser_dir" \
  "$browser_dir/chromium-headless-shell" \
  --disable-features=FontDataServiceLinux --disable-dev-shm-usage --no-zygote "--browser-subprocess-path=$0" "$@"
