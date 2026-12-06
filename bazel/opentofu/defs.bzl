"""OpenTofu tests and fixture generation backed by execution-platform tools.

The test runs the Rust `opentofu-runner` binary from //bazel/opentofu/runner, which stages the
infra/ tree and runs fmt, init, validate and test for the root.
"""

_TOOLCHAIN = "//bazel/opentofu:toolchain_type"

def _opentofu_runtime_impl(ctx):
    return [platform_common.ToolchainInfo(runtime = struct(
        tf = ctx.file.tofu,
        mirror = ctx.file.mirror,
        deps = [ctx.file.tofu, ctx.file.mirror],
    ))]

opentofu_runtime = rule(
    implementation = _opentofu_runtime_impl,
    attrs = {
        "mirror": attr.label(allow_single_file = True, cfg = "exec", mandatory = True),
        "tofu": attr.label(allow_single_file = True, cfg = "exec", mandatory = True),
    },
)

def _opentofu_toolchain_file_impl(ctx):
    runtime = ctx.toolchains[_TOOLCHAIN].runtime
    selected = getattr(runtime, ctx.attr.file)
    return [DefaultInfo(
        files = depset([selected]),
        runfiles = ctx.runfiles(files = [selected] + (runtime.deps if ctx.attr.file == "tf" else [])),
    )]

opentofu_toolchain_file = rule(
    implementation = _opentofu_toolchain_file_impl,
    attrs = {
        "file": attr.string(
            mandatory = True,
            values = ["tf", "mirror"],
            doc = "The toolchain file to expose: the tofu binary (`tf`) or the provider mirror (`mirror`).",
        ),
    },
    toolchains = [_TOOLCHAIN],
    doc = "Exposes a resolved toolchain file to the runner.",
)

def _upgrade_fixture_impl(ctx):
    runtime = ctx.toolchains[_TOOLCHAIN].runtime
    output = ctx.actions.declare_file(ctx.label.name + ".json")
    args = ctx.actions.args()
    args.add("--upgrade-fixture")
    args.add("--source-root", ctx.file.source_root.dirname or ".")
    args.add("--test-file", ctx.file.test_file.path)
    args.add("--tofu", runtime.tf.path)
    args.add("--provider-mirror", runtime.mirror.path)
    args.add("--output", output.path)
    args.add("--handoff-protocol", ctx.attr.handoff_protocol)
    ctx.actions.run(
        executable = ctx.executable._runner,
        arguments = [args],
        inputs = depset(ctx.files.srcs + [ctx.file.source_root, ctx.file.test_file, runtime.tf, runtime.mirror] + runtime.deps),
        tools = [ctx.attr._runner[DefaultInfo].files_to_run],
        outputs = [output],
        mnemonic = "UpgradeFixture",
    )
    return [DefaultInfo(files = depset([output]))]

upgrade_fixture = rule(
    implementation = _upgrade_fixture_impl,
    attrs = {
        "handoff_protocol": attr.string(
            mandatory = True,
            values = ["drain_before_release", "release_before_drain"],
        ),
        "source_root": attr.label(mandatory = True, allow_single_file = True),
        "srcs": attr.label_list(allow_files = True),
        "test_file": attr.label(
            default = "//bazel/opentofu/runner:upgrade_test",
            allow_single_file = True,
        ),
        "_runner": attr.label(
            default = "//bazel/opentofu/runner:opentofu-runner",
            executable = True,
            cfg = "exec",
        ),
    },
    toolchains = [_TOOLCHAIN],
)

def _opentofu_contract_test_impl(ctx):
    runtime = ctx.toolchains[_TOOLCHAIN].runtime

    executable = ctx.actions.declare_file(ctx.label.name)
    ctx.actions.symlink(
        output = executable,
        target_file = ctx.executable._runner,
        is_executable = True,
    )

    files = ctx.files.srcs + runtime.deps + [runtime.tf, runtime.mirror]
    environment = {
        "OPENTOFU_TOFU": runtime.tf.short_path,
        "OPENTOFU_PROVIDER_MIRROR": runtime.mirror.short_path,
        "OPENTOFU_ROOT": ctx.attr.root,
    }
    if bool(ctx.attr.test_file) == ctx.attr.all_files:
        fail("exactly one of test_file and all_files must be set")
    if ctx.attr.all_files:
        environment["OPENTOFU_ALL_TEST_FILES"] = "1"
    else:
        environment["OPENTOFU_TEST_FILE"] = ctx.attr.test_file
    if ctx.file.test_expectations:
        files.append(ctx.file.test_expectations)
        environment["OPENTOFU_TEST_EXPECTATIONS"] = ctx.file.test_expectations.short_path
    files.extend(ctx.files.root_overlays)
    if ctx.files.root_overlays:
        environment["OPENTOFU_ROOT_OVERLAYS"] = json.encode([file.short_path for file in ctx.files.root_overlays])
    runfiles = ctx.runfiles(files = files)
    runfiles = runfiles.merge(ctx.attr._runner[DefaultInfo].default_runfiles)
    return [
        DefaultInfo(executable = executable, runfiles = runfiles),
        RunEnvironmentInfo(environment = environment),
    ]

_opentofu_contract_test = rule(
    implementation = _opentofu_contract_test_impl,
    test = True,
    attrs = {
        "root": attr.string(
            mandatory = True,
            doc = "Module or root directory, relative to the sources directory.",
        ),
        "test_file": attr.string(
            doc = "The one test file to run, relative to root; unset when all_files is set.",
        ),
        "all_files": attr.bool(
            doc = "Run every test file of the root in a single `tofu test` invocation.",
        ),
        "test_expectations": attr.label(
            allow_single_file = [".json"],
            doc = "Explicit JSON file specifying plan, state and retention expectations.",
        ),
        "root_overlays": attr.label_list(
            allow_files = [".tf"],
            doc = "New test-only *_test.tf and *_override.tf files copied into the disposable root.",
        ),
        "srcs": attr.label_list(
            allow_files = True,
            doc = "Runtime files from infra/, configs/, or //:Cargo.toml that the test needs.",
        ),
        "_runner": attr.label(
            default = "//bazel/opentofu/runner:opentofu-runner",
            executable = True,
            cfg = "exec",
        ),
    },
    toolchains = [_TOOLCHAIN],
)

def _target_prefix():
    return native.package_name().split("/")[-1].replace("-", "_")

def _contract_name(file):
    prefix = _target_prefix()
    stem = file.split("/")[-1].removesuffix(".tftest.hcl").replace("-", "_")
    return (stem if stem == prefix or stem.startswith(prefix + "_") else prefix + "_" + stem) + "_contract"

def opentofu_module_tests(deps = [], expectations = {}, root_overlays = []):
    """Runs `tofu fmt`, `init`, `validate` and `tofu test` for every test file of the OpenTofu root in this package.

    The package must live under infra/. Each `*.tftest.hcl` file in the package or its `tests/`
    directory gets its own contract test, so a failure names the file. A package with several test
    files also gets `<package>_isolation_contract`, which runs all of them in one invocation: test
    files share one configuration tree there, and per-file runs cannot show state leaking between
    them. The macro declares the public `sources` filegroup that other roots list in their `deps`.

    Args:
        deps: Further files the root needs, such as module `sources`, files in configs/, or //:Cargo.toml.
        expectations: Optional JSON label of test expectations per test file, keyed by its package-relative path.
        root_overlays: New test-only configuration runfiles installed only in the staged root.
    """
    if not native.existing_rule("sources"):
        native.filegroup(
            name = "sources",
            srcs = native.glob(["*.tf"]) + native.glob(["*.tftpl", "*.json"], allow_empty = True),
            visibility = ["//visibility:public"],
        )
    files = sorted(native.glob(["*.tftest.hcl", "tests/*.tftest.hcl"], allow_empty = True))
    if not files:
        fail("no *.tftest.hcl file in " + native.package_name())
    for file in expectations:
        if file not in files:
            fail("expectations name a test file that does not exist: " + file)
    common = dict(
        root = native.package_name(),
        root_overlays = root_overlays,
        srcs = [":sources"] + deps + files,
        # The watchdog only, never a verdict: long, so load does not kill the run.
        timeout = "long",
        size = "small",
        tags = ["opentofu"],
    )
    for file in files:
        _opentofu_contract_test(
            name = _contract_name(file),
            test_file = file,
            test_expectations = expectations.get(file),
            **common
        )
    if len(files) > 1:
        _opentofu_contract_test(name = _target_prefix() + "_isolation_contract", all_files = True, **common)
