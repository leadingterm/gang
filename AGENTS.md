# Gang development

Use the pinned Nix devShell and `--config=gang` for development builds and tests. Run agent Bazel commands under `nice -n 15`, and prefer focused targets during development. Use `--config=local` for native Darwin checks.

See [Build](README.md#build) for credentials, execution platforms, startup bounds, and release qualification.
