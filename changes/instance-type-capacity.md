### Changed

- Size each fleet by the last usable capacity each of its instance types advertised, with the configured estimate standing in for types not yet observed.
  A homogeneous fleet is sized by what its workers advertise, also above the estimate; a mixed fleet by its smallest launchable type; observations outlive the workers that made them.
  Workers register their instance type, and `[[fleets]] instance_types` lists the types a fleet may launch; the deployment module renders it. A fleet without it is never sized above its estimate.
