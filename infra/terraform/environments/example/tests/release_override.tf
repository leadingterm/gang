module "gang" {
  release_tag = "v${regex("(?ms)^\\[workspace\\.package\\]$.*?^version = \"([^\"]+)\"$", file("${path.module}/../../../../Cargo.toml"))[0]}"
}
