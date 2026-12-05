"""Pinned Debian package repository."""

def _debian_packages_impl(ctx):
    lock = json.decode(ctx.read(ctx.attr.packages))
    packages = lock[ctx.attr.arch]
    downloads = []
    for package in packages:
        pool, sha256 = package
        archive = "debian-security" if pool.startswith("pool/updates/") else "debian"
        mirror = "https://security.debian.org/" if archive == "debian-security" else "https://deb.debian.org/"
        path = "_downloads/" + pool.rpartition("/")[2]
        download = ctx.download(
            url = [
                mirror + archive + "/" + pool,
                "https://snapshot.debian.org/archive/{}/{}/{}".format(archive, lock["snapshot"], pool),
            ],
            output = path,
            sha256 = sha256,
            block = False,
        )
        downloads.append((path, download))

    for path, download in downloads:
        download.wait()
        ctx.extract(path, "_deb")
        payloads = [file for file in ctx.path("_deb").readdir() if file.basename.startswith("data.tar.")]
        if len(payloads) != 1:
            fail("expected one Debian package payload in " + path)
        ctx.extract(payloads[0], "root")
        ctx.delete("_deb")

    ctx.delete("_downloads")
    ctx.download_and_extract(
        url = ctx.attr.browser_url,
        output = "root/usr/lib/chromium",
        sha256 = ctx.attr.browser_sha256,
        stripPrefix = "chrome-linux",
    )
    for directory, keep in ctx.attr.keep.items():
        for entry in ctx.path(directory).readdir():
            if entry.basename not in keep:
                ctx.delete(entry)

    for source, destination in ctx.attr.renames.items():
        ctx.rename(source, destination)
    ctx.file("BUILD.bazel", """filegroup(
    name = "runtime",
    testonly = True,
    srcs = ["root"],
    visibility = ["//visibility:public"],
)
""")
    return ctx.repo_metadata(reproducible = True)

debian_packages = repository_rule(
    implementation = _debian_packages_impl,
    attrs = {
        "arch": attr.string(mandatory = True),
        "browser_sha256": attr.string(mandatory = True),
        "browser_url": attr.string(mandatory = True),
        "packages": attr.label(allow_single_file = True, mandatory = True),
        "keep": attr.string_list_dict(),
        "renames": attr.string_dict(),
    },
)
