### Changed

- A change confined to configuration only the controller reads (for example `[server.cache_admission]`, `[server.leadership]`, `[scaling]`, `[dashboard]`, identity providers or roles) no longer replaces the worker launch templates, so it no longer rolls the worker fleet. Workers pin the configuration generation in effect when a worker-read path last changed; the controller still pins the newest. The deployment module exports `worker_config_parameter_reference` next to `config_parameter_reference`.

### Upgrade notes

- The first plan after this upgrade replaces the worker generation pointer together with the release change, so it rolls workers once, as the release already does.
