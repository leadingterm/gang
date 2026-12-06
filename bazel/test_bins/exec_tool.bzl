"""Expose a tool built for the execution platform as a test runfile."""

def _exec_tool_impl(ctx):
    tool = ctx.attr.tool[DefaultInfo]
    runfiles = ctx.runfiles(transitive_files = tool.files)
    if tool.default_runfiles != None:
        runfiles = runfiles.merge(tool.default_runfiles)
    return [DefaultInfo(files = tool.files, runfiles = runfiles)]

exec_tool = rule(
    implementation = _exec_tool_impl,
    attrs = {"tool": attr.label(allow_files = True, cfg = "exec", mandatory = True)},
)
