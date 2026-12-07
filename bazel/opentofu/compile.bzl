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
        content = """#!/bin/sh
set -eu
root="$TEST_SRCDIR/$TEST_WORKSPACE"
work="$TEST_TMPDIR/opentofu"
mkdir -p "$work"
tar -xf "$root/opentofu-regression-source.tar" -C "$work"
cd "$work/internal/tofu"
"$root/opentofu-regression.bin" -test.v -test.run '^(TestNodeForgetResourceInstanceReferences|TestSkipDestroy_.*|TestContext2Plan_closesProvidersOfAFailedWalk|TestTransformForTestResetsFileOverrides)$' > "$TEST_TMPDIR/results" 2>&1 || { cat "$TEST_TMPDIR/results"; exit 1; }
cat "$TEST_TMPDIR/results"
grep -q '^--- PASS: TestNodeForgetResourceInstanceReferences ' "$TEST_TMPDIR/results" || { echo 'forget regression did not pass' >&2; exit 1; }
grep -q '^--- PASS: TestSkipDestroy_' "$TEST_TMPDIR/results" || { echo 'skip-destroy regressions did not pass' >&2; exit 1; }
grep -q '^--- PASS: TestTransformForTestResetsFileOverrides ' "$TEST_TMPDIR/results" || { echo 'override reset regression did not pass' >&2; exit 1; }
if grep -q '^--- SKIP: TestSkipDestroy_' "$TEST_TMPDIR/results"; then echo 'skip-destroy regression skipped' >&2; exit 1; fi
grep -q '^--- PASS: TestContext2Plan_closesProvidersOfAFailedWalk ' "$TEST_TMPDIR/results" || { echo 'provider-close regression did not pass' >&2; exit 1; }
""",
    )
    return [DefaultInfo(
        executable = executable,
        runfiles = ctx.runfiles(symlinks = {
            "opentofu-regression-source.tar": ctx.file.source,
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
    attrs = _attrs,
    test = True,
)
