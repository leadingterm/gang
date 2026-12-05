#!/bin/sh
set -eu

directory=${0%/*}
multiarch="%{multiarch}"
cd "$directory"
runtime="$PWD/runtime"

if [ "${1:-}" = --gang-zygote ]; then
  shift 2
fi

# --headless does not require a display server, and --no-sandbox delegates isolation to Bazel.
# Disable background networking and updates; bypass proxies and resolve only fixture hosts.
set -- --headless --no-sandbox --disable-background-networking --disable-component-update --no-proxy-server \
  "--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE localhost, EXCLUDE 127.0.0.1" "$@"

if [ -z "$multiarch" ]; then
  # Never start Crashpad with a database in the host's Application Support directory.
  exec "$runtime/headless_shell" --disable-crashpad-for-testing "$@"
fi

export FONTCONFIG_FILE="$PWD/fonts.conf"
export XDG_CACHE_HOME="${XDG_CACHE_HOME:-${TEST_TMPDIR:?}/cache}"
browser_dir="$runtime/usr/lib/chromium"
libraries="$runtime/lib/$multiarch:$runtime/usr/lib/$multiarch"
# --inhibit-cache excludes the worker's ld.so.cache; --library-path finds the declared libraries.
# Use the wrapper for both direct children and zygotes: /proc/self/exe names the loader.
# Recheck this flag on repin: Chromium 156's FontDataServiceLinux aborts in Skia's FontConfigInterface::countFamilies().
exec "$browser_dir/loader" --inhibit-cache \
  --library-path "$libraries:$runtime/usr/lib/$multiarch/pulseaudio:$browser_dir" \
  "$browser_dir/chromium-headless-shell" \
  --disable-features=FontDataServiceLinux --disable-dev-shm-usage \
  "--zygote-cmd-prefix=./${0##*/} --gang-zygote" "--browser-subprocess-path=$PWD/${0##*/}" "$@"
