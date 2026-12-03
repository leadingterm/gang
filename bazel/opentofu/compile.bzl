"""Build the static OpenTofu CLI for the selected execution architecture."""

def _compile_impl(ctx):
    tofu = ctx.actions.declare_file("bin/tofu")
    args = ctx.actions.args()
    args.add(ctx.file.sdk)
    args.add(ctx.file.source)
    args.add(tofu)
    ctx.actions.run_shell(
        arguments = [args],
        command = """
set -eu
output="$PWD/$3"
cache=$(mktemp -d)
trap 'rm -rf "$cache"' EXIT
export GOROOT="$cache/go" GOCACHE="$cache/cache" GOMODCACHE="$cache/modules" GOPATH="$cache"
export GOFLAGS="" GOENV=off GOTOOLCHAIN=local GOWORK=off CGO_ENABLED=0 GOPROXY=off
mkdir -p "$GOROOT" "$cache/src"
tar -xzf "$1" -C "$GOROOT" --strip-components=1
tar -xf "$2" -C "$cache/src"
cd "$cache/src"
"$GOROOT/bin/go" build -mod=vendor -buildvcs=false -trimpath -o "$output" ./cmd/tofu
""",
        inputs = [ctx.file.sdk, ctx.file.source],
        mnemonic = "OpenTofuCompile",
        outputs = [tofu],
        use_default_shell_env = True,
    )
    return [DefaultInfo(files = depset([tofu]))]

opentofu_compile = rule(
    implementation = _compile_impl,
    attrs = {
        "sdk": attr.label(allow_single_file = True, cfg = "exec", mandatory = True),
        "source": attr.label(allow_single_file = True, mandatory = True),
    },
)
