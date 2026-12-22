"""A Bazel repository cache holding every file a MODULE.bazel.lock selects.

A build run with `--lockfile_mode=error --repository_cache=<cache>` over that lock finds each registry file and each
module archive, patch and overlay in the cache, so it reaches no network. The lock is the only list of what is
fetched: this rule reads it and nothing else.
"""

_CACHE = "cache/content_addressable/sha256/{}/file"
_SOURCE_JSON = "/source.json"
_SHA256 = "sha256-"

def _archive_downloads(ctx, source_url, source):
    """The (url, integrity) of the archive, patches and overlay files a `source.json` names."""
    if source.get("type", "archive") != "archive":
        fail("{} is a {} module: only archive modules can be cached".format(source_url, source["type"]))
    base = source_url[:-len("source.json")]
    downloads = [(source["url"], source["integrity"])]
    for name, integrity in source.get("patches", {}).items():
        downloads.append((base + "patches/" + name, integrity))
    for name, integrity in source.get("overlay", {}).items():
        downloads.append((base + "overlay/" + name, integrity))
    for url, integrity in downloads:
        if not integrity.startswith(_SHA256):
            fail("{} has integrity {}: only sha256 is cached".format(url, integrity))
    return downloads

def _impl(ctx):
    registry_files = json.decode(ctx.read(ctx.attr.lock))["registryFileHashes"]
    pending = [
        ctx.download(url = url, output = _CACHE.format(digest), sha256 = digest, block = False)
        for url, digest in registry_files.items()
    ]
    for download in pending:
        download.wait()

    downloads = []
    for url, digest in registry_files.items():
        if url.endswith(_SOURCE_JSON):
            source = json.decode(ctx.read(_CACHE.format(digest)))
            downloads.extend(_archive_downloads(ctx, url, source))
    pending = [
        (index, ctx.download(url = url, output = "archives/{}".format(index), integrity = integrity, block = False))
        for index, (url, integrity) in enumerate(downloads)
    ]
    for index, download in pending:
        ctx.rename("archives/{}".format(index), _CACHE.format(download.wait().sha256))

    ctx.file("BUILD.bazel", 'exports_files(["cache"])\n')
    return ctx.repo_metadata(reproducible = True)

module_cache = repository_rule(
    implementation = _impl,
    attrs = {
        "lock": attr.label(
            allow_single_file = True,
            mandatory = True,
            doc = "The MODULE.bazel.lock whose registry files, archives, patches and overlays the cache holds.",
        ),
    },
    doc = "A repository cache directory, `cache`, for builds that run with `--lockfile_mode=error` over `lock`.",
)
