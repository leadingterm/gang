cc_binary(
    name = "zstd",
    srcs = glob([
        "lib/*.h",
        "lib/common/*.c",
        "lib/common/*.h",
        "lib/compress/*.c",
        "lib/compress/*.h",
        "lib/decompress/*.c",
        "lib/decompress/*.h",
        "programs/fileio*.c",
        "programs/*.h",
    ]) + [
        "programs/timefn.c",
        "programs/util.c",
        "programs/zstdcli.c",
    ],
    includes = ["lib", "lib/common"],
    local_defines = ["ZSTD_DISABLE_ASM", "ZSTD_NOBENCH", "ZSTD_NODICT", "ZSTD_NOTRACE", "ZSTD_LEGACY_SUPPORT=0"],
    visibility = ["//visibility:public"],
)
