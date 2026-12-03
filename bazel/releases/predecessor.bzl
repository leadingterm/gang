"""Download the pinned predecessor's release artifact or deployment source."""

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

    ctx.download_and_extract(
        url = "https://codeload.github.com/leadingterm/gang/tar.gz/refs/tags/" + tag,
        sha256 = pin["source"],
        type = "tar.gz",
        stripPrefix = "gang-" + tag[1:],
    )
    result = ctx.execute(["find", "infra", "configs", "-type", "f", "(", "-name", "BUILD", "-o", "-name", "BUILD.bazel", ")", "-delete"])
    if result.return_code:
        fail("could not expose predecessor deployment sources: " + result.stderr)
    ctx.file("BUILD.bazel", ctx.attr.source_build)
    return ctx.repo_metadata(reproducible = True)

predecessor = repository_rule(
    implementation = _predecessor_impl,
    attrs = {
        "arch": attr.string(values = ["", "aarch64", "x86_64"]),
        "pin": attr.label(default = "//bazel/releases:predecessor.json"),
        "source_build": attr.string(),
    },
)
