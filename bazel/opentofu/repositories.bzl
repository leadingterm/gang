"""Fetch the patched source and its verified modules, and the provider mirror."""

def _fetch_module_proxy(ctx):
    pins = json.decode(ctx.read(ctx.attr.modules))
    if not pins:
        fail("the OpenTofu module lock is empty")
    downloads = []
    for path, sha256 in sorted(pins.items()):
        if any([part in ["", ".", ".."] for part in path.split("/")]) or "/@v/" not in path:
            fail("invalid OpenTofu module proxy path: " + path)
        if len(sha256) != 64:
            fail("missing SHA-256 for OpenTofu module proxy file: " + path)
        downloads.append(ctx.download(
            url = "https://proxy.golang.org/" + path,
            output = "_go_proxy/" + path,
            sha256 = sha256,
            block = False,
        ))
    for download in downloads:
        download.wait()
    return "file://" + str(ctx.path("_go_proxy")).replace("%", "%25").replace("?", "%3F").replace("#", "%23")

def _source_impl(ctx):
    module = "github.com/opentofu/opentofu"
    version = "v" + ctx.attr.version
    ctx.download_and_extract(
        url = "https://proxy.golang.org/{}/@v/{}.zip".format(module, version),
        stripPrefix = "{}@{}".format(module, version),
        sha256 = ctx.attr.sha256,
    )

    # The same grammar as the flake and tools/opentofu-patches_test.sh: one name per line, each line ending in a newline.
    names = ctx.read(ctx.attr.series).split("\n")
    if names.pop() != "" or not names or "" in names:
        fail("patches/opentofu/series must end with a newline, hold no blank line and list a patch")
    for name in names:
        ctx.patch(Label("//:patches/opentofu/" + name), strip = 1)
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
    proxy = _fetch_module_proxy(ctx)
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
            "GOPROXY": proxy,
            "GONOSUMDB": "",
            "GONOPROXY": "",
            "GOINSECURE": "",
            "GOPRIVATE": "",
            "GOSUMDB": "off",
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
    ctx.delete("_go_proxy")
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
        "modules": attr.label(allow_single_file = True, mandatory = True),
        "version": attr.string(mandatory = True),
        "sha256": attr.string(mandatory = True),
        "series": attr.label(
            allow_single_file = True,
            mandatory = True,
            doc = "The patch file names under patches/opentofu, in application order, one per line.",
        ),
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
