### Fixed

- A connection whose `TCP_USER_TIMEOUT` cannot be set is now served without it, with a warning, instead of failing the accept: a failed accept makes the listener back off and delay every other client.
