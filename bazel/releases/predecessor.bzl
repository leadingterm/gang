"""Materialize a checksum-pinned predecessor release input."""

def _predecessor_impl(ctx):
    pin = json.decode(ctx.read(ctx.attr.pin))
    tag = pin["tag"]
    if ctx.attr.arch:
        ctx.download(
            url = "https://github.com/leadingterm/gang/releases/download/{}/gang-{}-unknown-linux-musl".format(tag, ctx.attr.arch),
            output = "gang",
            executable = True,
            sha256 = pin["binaries"][ctx.attr.arch],
        )
        ctx.file("BUILD.bazel", 'exports_files(["gang"])\n')
        return ctx.repo_metadata(reproducible = True)

    bootstrap = pin.get("bootstrap")
    if bootstrap != None:
        url = "file://" + str(ctx.path(Label("//bazel/releases:" + bootstrap)))
    else:
        url = "https://github.com/leadingterm/gang/releases/download/{}/gang-upgrade-fixture.json".format(tag)
    ctx.download(url = url, output = "gang-upgrade-fixture.json", sha256 = pin["fixture"])
    ctx.file("BUILD.bazel", 'exports_files(["gang-upgrade-fixture.json"])\n')
    return ctx.repo_metadata(reproducible = True)

predecessor = repository_rule(
    implementation = _predecessor_impl,
    attrs = {
        "arch": attr.string(values = ["", "aarch64", "x86_64"]),
        "pin": attr.label(default = "//bazel/releases:predecessor.json"),
    },
)
