### Changed

- Size each fleet by the minimum usable capacity its instance types last advertised, also above the configured estimate, which applies only until a worker of a declared type registers.
  An unseen declared type is sized like the observed ones, since a fleet's types share one size (ADR-69); observations of declared types outlive the workers that made them, while an undeclared type, or workers reporting none, count only while connected.
  Workers register their instance type, and `[[fleets]] instance_types` lists the types a fleet may launch; the deployment module renders it. A fleet without it is never sized above its estimate.
