"""Pinned Chromium runtimes and their test launcher."""

_MULTIARCH = {
    "amd64": "x86_64-linux-gnu",
    "arm64": "aarch64-linux-gnu",
    "": "",
}

def _chromium_impl(ctx):
    launcher = ctx.actions.declare_file(ctx.label.name)
    ctx.actions.expand_template(
        template = ctx.file._launcher,
        output = launcher,
        is_executable = True,
        substitutions = {"%{multiarch}": _MULTIARCH[ctx.attr.debian_arch]},
    )
    package = ctx.label.package
    files = {package + "/runtime": ctx.file.runtime}
    for font in ctx.files.fonts:
        files[package + "/fonts/" + font.basename] = font

    return [DefaultInfo(
        executable = launcher,
        runfiles = ctx.runfiles(files = [ctx.file._fontconfig], symlinks = files),
    )]

chromium = rule(
    implementation = _chromium_impl,
    executable = True,
    attrs = {
        "debian_arch": attr.string(),
        "fonts": attr.label(allow_files = True, mandatory = True),
        "runtime": attr.label(allow_single_file = True, mandatory = True),
        "_fontconfig": attr.label(default = ":fonts.conf", allow_single_file = True),
        "_launcher": attr.label(default = ":launch.sh", allow_single_file = True),
    },
)
