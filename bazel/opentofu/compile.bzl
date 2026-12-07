"""Build OpenTofu and its regression tests from the same verified inputs."""

def _build(ctx, output, command, mnemonic):
    args = ctx.actions.args()
    args.add(ctx.file.sdk)
    args.add(ctx.file.source)
    args.add(output)
    ctx.actions.run_shell(
        arguments = [args],
        command = """
set -eu
output="$PWD/$3"
cache=$(mktemp -d)
trap 'rm -rf "$cache"' EXIT
export GOROOT="$cache/go" GOCACHE="$cache/cache" GOMODCACHE="$cache/modules" GOPATH="$cache"
export GOFLAGS="" GOENV=off GOTOOLCHAIN=local GOWORK=off CGO_ENABLED=0 GOPROXY=off GOSUMDB=off
mkdir -p "$GOROOT" "$cache/src"
tar -xzf "$1" -C "$GOROOT" --strip-components=1
tar -xf "$2" -C "$cache/src"
cd "$cache/src"
"$GOROOT/bin/go" %s
""" % command,
        inputs = [ctx.file.sdk, ctx.file.source],
        mnemonic = mnemonic,
        outputs = [output],
        use_default_shell_env = True,
    )

def _compile_impl(ctx):
    tofu = ctx.actions.declare_file("bin/tofu")
    _build(ctx, tofu, 'build -mod=vendor -buildvcs=false -trimpath -o "$output" ./cmd/tofu', "OpenTofuCompile")
    return [DefaultInfo(files = depset([tofu]))]

def _regression_impl(ctx):
    binary = ctx.actions.declare_file(ctx.label.name + ".bin")
    _build(ctx, binary, 'test -c -mod=vendor -buildvcs=false -trimpath -o "$output" ./internal/tofu', "OpenTofuRegressionCompile")
    executable = ctx.actions.declare_file(ctx.label.name + ".sh")
    ctx.actions.write(
        output = executable,
        is_executable = True,
        content = """#!/usr/bin/env bash
set -euo pipefail
root="$TEST_SRCDIR/$TEST_WORKSPACE"
work="$TEST_TMPDIR/opentofu"
mkdir -p "$work"
tar -xf "$root/opentofu-regression-source.tar" -C "$work"
cd "$work/internal/tofu"
. "$root/opentofu-regressions.sh"
regressions_read "$root/opentofu-regressions"
results="$TEST_TMPDIR/results"
"$root/opentofu-regression.bin" -test.v -test.run "$(regressions_pattern)" >"$results" 2>&1 || { printf '%s\n' "$(<"$results")"; exit 1; }
printf '%s\n' "$(<"$results")"
regressions_verify "$results"
""",
    )
    return [DefaultInfo(
        executable = executable,
        runfiles = ctx.runfiles(symlinks = {
            "opentofu-regression-source.tar": ctx.file.source,
            "opentofu-regressions": ctx.file.regressions,
            "opentofu-regressions.sh": ctx.file.checker,
            "opentofu-regression.bin": binary,
        }),
    )]

_attrs = {
    "sdk": attr.label(allow_single_file = True, cfg = "exec", mandatory = True),
    "source": attr.label(allow_single_file = True, mandatory = True),
}

opentofu_compile = rule(
    implementation = _compile_impl,
    attrs = _attrs,
)

opentofu_regression_test = rule(
    implementation = _regression_impl,
    attrs = dict(
        _attrs,
        regressions = attr.label(
            allow_single_file = True,
            mandatory = True,
            doc = "Names or name prefixes of the Go tests that must pass, one per line (patches/opentofu/regressions).",
        ),
        checker = attr.label(
            allow_single_file = True,
            mandatory = True,
            doc = "The shell library that reads the regression list and judges the run (tools/opentofu-regressions.sh).",
        ),
    ),
    test = True,
)
