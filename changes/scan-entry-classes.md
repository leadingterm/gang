### Changed

- A dispatch scan decides a blocked queued action once for each class of identical actions instead of once per action, which cuts the controller CPU spent on a large blocked backlog: about nine in ten evaluations in the mixed-size scenario. Actions are in one class when they differ in nothing a placement reads. `[server] dispatch_class_limit` (default `64`) bounds how many classes a scan remembers, and `gang.scheduler.scan.entries{segment,outcome}` counts the entries a scan evaluated and those that took a class's verdict.
