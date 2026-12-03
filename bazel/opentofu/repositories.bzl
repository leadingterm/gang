"""Fetch the patched source and its verified modules, and the provider mirror."""

def _source_impl(ctx):
    module = "github.com/opentofu/opentofu"
    version = "v" + ctx.attr.version
    ctx.download_and_extract(
        url = "https://proxy.golang.org/{}/@v/{}.zip".format(module, version),
        stripPrefix = "{}@{}".format(module, version),
        sha256 = ctx.attr.sha256,
    )
    ctx.patch(ctx.attr.patch, strip = 1)
    mod = ctx.read("go.mod")
    sums = ctx.read("go.sum")
    if ctx.os.name == "mac os x" and ctx.os.arch in ["aarch64", "arm64"]:
        host = "darwin_arm64"
    elif ctx.os.name.startswith("linux") and ctx.os.arch in ["aarch64", "arm64", "x86_64", "amd64"]:
        host = "linux_x86_64" if ctx.os.arch in ["amd64", "x86_64"] else "linux_arm64"
    else:
        fail("unsupported OpenTofu repository host: {} {}".format(ctx.os.name, ctx.os.arch))
    ctx.extract(
        ctx.path(Label("@opentofu_go_" + host + "//file:go.tar.gz")),
        output = "_go_sdk",
        stripPrefix = "go",
    )
    go = ctx.path("_go_sdk/bin/go")
    progress = ctx.execute(
        [go, "mod", "vendor"],
        timeout = 600,
        environment = {
            "GOENV": "off",
            "GOWORK": "off",
            "GOFLAGS": "",
            "GOTOOLCHAIN": "local",
            "GOMAXPROCS": "2",
            "GOCACHE": str(ctx.path("_go_cache")),
            "GOMODCACHE": str(ctx.path("_go_modules")),
            "GOPROXY": "https://proxy.golang.org",
            "GONOSUMDB": "",
            "GONOPROXY": "",
            "GOINSECURE": "",
            "GOPRIVATE": "",
            "GOSUMDB": "sum.golang.org",
            "GOVCS": "*:off",
            "GOROOT": str(go.dirname.dirname),
        },
    )
    if progress.return_code:
        fail("OpenTofu dependency verification failed: " + progress.stderr)
    if mod != ctx.read("go.mod") or sums != ctx.read("go.sum"):
        fail("OpenTofu dependency resolution modified a pinned module manifest")
    ctx.delete("_go_cache")
    ctx.delete("_go_modules")
    archive = ctx.execute(
        [go, "run", str(ctx.path(ctx.attr._archive))],
        timeout = 600,
        environment = {
            "GO111MODULE": "off",
            "GOENV": "off",
            "GOWORK": "off",
            "GOFLAGS": "",
            "GOTOOLCHAIN": "local",
            "CGO_ENABLED": "0",
            "GOPROXY": "off",
            "GOSUMDB": "off",
            "GOROOT": str(go.dirname.dirname),
            "GOCACHE": str(ctx.path("_go_cache")),
            "GOPATH": str(ctx.path("_go_path")),
        },
    )
    if archive.return_code:
        fail("could not package verified OpenTofu sources: " + archive.stderr)
    ctx.delete("_go_cache")
    ctx.delete("_go_sdk")
    ctx.delete("_go_path")
    ctx.file("BUILD.bazel", 'exports_files(["source.tar"])\n')
    return ctx.repo_metadata(reproducible = True)

opentofu_source = repository_rule(
    implementation = _source_impl,
    attrs = {
        "_archive": attr.label(default = Label("//bazel/opentofu:archive.go"), allow_single_file = True),
        "version": attr.string(mandatory = True),
        "sha256": attr.string(mandatory = True),
        "patch": attr.label(allow_single_file = True, mandatory = True),
    },
)

def _mirror_impl(ctx):
    for provider, digest in ctx.attr.providers.items():
        source, version = provider.split(":")
        name = source.split("/")[1]
        filename = "terraform-provider-{}_{}_{}.zip".format(name, version, ctx.attr.platform)
        ctx.download(
            url = "https://github.com/opentofu/terraform-provider-{}/releases/download/v{}/{}".format(name, version, filename),
            sha256 = digest,
            output = "mirror/registry.opentofu.org/{}/{}".format(source, filename),
        )
    ctx.file("BUILD.bazel", 'exports_files(["mirror"])\n')
    return ctx.repo_metadata(reproducible = True)

provider_mirror = repository_rule(
    implementation = _mirror_impl,
    attrs = {
        "platform": attr.string(mandatory = True),
        "providers": attr.string_dict(mandatory = True),
    },
)
