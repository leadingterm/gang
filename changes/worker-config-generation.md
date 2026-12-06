### Changed

- A change confined to configuration only the controller reads (for example `[server.cache_admission]`, `[server.leadership]`, `[scaling]`, `[dashboard]`, identity providers or roles, or a fleet's `max_instances`) no longer replaces the worker launch templates, so it no longer rolls the worker fleet. Each fleet's workers pin the configuration generation in effect when the keys that fleet reads last changed, so a change to one fleet's worker-read keys rolls only that fleet; the controller still pins the newest generation. The deployment module exports `worker_config_parameter_references` (a map by fleet name) next to `config_parameter_reference`, and the `worker-fleet` module takes the reference per fleet in `fleets[].config_parameter_reference` instead of one top-level variable.
- `extra_config_toml` is validated at plan time: multi-line strings, multi-line arrays or inline tables, inline values above a worker-read path, and quoted keys with whitespace or dots are rejected, because the module cannot tell which fleets read them. Write such values on one line.

### Upgrade notes

- The first apply after this upgrade creates one worker generation pointer per fleet together with the release change, so it rolls workers once, as the release already does. Retained configuration generations must not be pruned while any fleet's launch template pins them.
- Callers that use the `worker-fleet` module directly must replace the `config_parameter_reference` variable with `config_parameter_reference` on each `fleets` entry.
