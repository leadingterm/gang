### Fixed

- Public cache RPCs use independent count guards and a shared payload byte budget.
  Small metadata calls no longer consume a slot sized for a maximum-size message,
  and requests refused under byte pressure receive a retry hint.
