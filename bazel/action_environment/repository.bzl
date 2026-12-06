"""Repository exposing the action environment pinned in every remote action key: selected by the Gang Bazel rc (`GANG_ACTION_ENVIRONMENT`) or, in the Gang repository, by the checked-in rootfs identity lock."""

_HEX_DIGITS = "0123456789abcdef"

def _is_valid_identity(identity):
    is_digest = len(identity) == 64 and all([c in _HEX_DIGITS for c in identity.elems()])
    return is_digest or (identity.startswith("host:") and len(identity) > 5)

def _identity(ctx):
    identity = ctx.os.environ.get("GANG_ACTION_ENVIRONMENT", "")
    if identity:
        return identity
    if not ctx.attr.identity:
        return ""
    ctx.watch(ctx.attr.identity)
    return ctx.read(ctx.attr.identity).strip()

def _action_environment_impl(ctx):
    identity = _identity(ctx)
    if identity and not _is_valid_identity(identity):
        fail("invalid GANG_ACTION_ENVIRONMENT or rootfs identity %r: expected 64 lowercase hex digits or host:<name>" % identity)
    properties = {"gang_action_environment": identity} if identity else {}
    ctx.file("defs.bzl", "EXEC_PROPERTIES = %s\n" % repr(properties))
    ctx.file("BUILD.bazel", """load(\":defs.bzl\", \"EXEC_PROPERTIES\")
platform(
    name = \"environment\",
    exec_properties = EXEC_PROPERTIES,
    visibility = [\"//visibility:public\"],
)
""")

action_environment_repository = repository_rule(
    implementation = _action_environment_impl,
    attrs = {"identity": attr.label(allow_single_file = True)},
    environ = ["GANG_ACTION_ENVIRONMENT"],
)
