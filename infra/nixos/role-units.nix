{
  controller = {
    "gang-server.service" = "requires gang-config.service and runs on the gang.toml it writes";
    "gang-server-logs.service" = "requires gang-config.service and gets the controller log destination from EC2 user data";
  };
  worker = {
    "gang-scratch.service" = "requires gang-config.service and reads the scratch mount point from the gang.toml it writes";
    "gang-worker.service" = "requires gang-config.service and runs on the gang.toml it writes";
    "gang-worker-logs.service" = "requires gang-config.service and gets the worker log destination from EC2 user data";
  };
}
