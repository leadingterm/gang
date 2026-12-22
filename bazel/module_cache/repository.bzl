"""A Bazel repository cache holding every file a MODULE.bazel.lock selects.

A build run with `--lockfile_mode=error --repository_cache=<cache>` over that lock finds each registry file and each
module archive, patch and overlay in the cache, so it reaches no network. The lock is the only list of what is
fetched: this rule reads it and nothing else.

Bazel downloads a module archive with its URL as the canonical id and hits the cache only on an entry that carries the
marker `id-<sha256 of the URL>` beside the file, so the rule writes that marker for every archive.
"""

_CACHE = "cache/content_addressable/sha256/{}/file"
_SOURCE_JSON = "/source.json"
_SHA256 = "sha256-"

def _archive_downloads(source_url, source):
    """The (url, integrity, is archive) of the archive, patches and overlay files a `source.json` names."""
    if source.get("type", "archive") != "archive":
        fail("{} is a {} module: only archive modules can be cached".format(source_url, source["type"]))
    base = source_url[:-len("source.json")]
    downloads = [(source["url"], source["integrity"], True)]
    for name, integrity in source.get("patches", {}).items():
        downloads.append((base + "patches/" + name, integrity, False))
    for name, integrity in source.get("overlay", {}).items():
        downloads.append((base + "overlay/" + name, integrity, False))
    for url, integrity, _ in downloads:
        if not integrity.startswith(_SHA256):
            fail("{} has integrity {}: only sha256 is cached".format(url, integrity))
    return downloads

def _sha256(ctx, text, index):
    """The sha256 of `text`, which Bazel computes as it downloads a file: here, from a file of it."""
    ctx.file("canonical/{}".format(index), text)
    return ctx.download(url = "file://" + str(ctx.path("canonical/{}".format(index))), output = "canonical/{}.copy".format(index)).sha256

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
            downloads.extend(_archive_downloads(url, source))
    pending = [
        (index, url, is_archive, ctx.download(url = url, output = "archives/{}".format(index), integrity = integrity, block = False))
        for index, (url, integrity, is_archive) in enumerate(downloads)
    ]
    for index, url, is_archive, download in pending:
        entry = _CACHE.format(download.wait().sha256)
        ctx.rename("archives/{}".format(index), entry)
        if is_archive:
            ctx.file("{}/id-{}".format(entry[:-len("/file")], _sha256(ctx, url, index)), "")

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
