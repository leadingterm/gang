"""Repository exposing the action environment the Gang Bazel rc pins in every remote action key (`GANG_ACTION_ENVIRONMENT`); empty when the workspace is not pinned."""

_HEX_DIGITS = "0123456789abcdef"
_HOST_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._-"
_HOST_PREFIX = "host:"

# The grammar of Rust's `ActionEnvironment` (crates/gang-types/src/action_environment.rs).
def _is_valid_identity(identity):
    if identity.startswith(_HOST_PREFIX):
        host = identity[len(_HOST_PREFIX):]
        return len(host) > 0 and all([c in _HOST_CHARS for c in host.elems()])
    return len(identity) == 64 and all([c in _HEX_DIGITS for c in identity.elems()])

def _action_environment_impl(ctx):
    identity = ctx.os.environ.get("GANG_ACTION_ENVIRONMENT", "")
    if identity and not _is_valid_identity(identity):
        fail("invalid GANG_ACTION_ENVIRONMENT %r: expected 64 lowercase hex digits or host:<name>" % identity)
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
    environ = ["GANG_ACTION_ENVIRONMENT"],
)
