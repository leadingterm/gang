### Security

- A bearer or session token is now refused when its identity provider is no longer one of the token plugin's `providers`, instead of staying valid until it expires. Removing a provider from the configuration revokes the tokens it minted as soon as a controller runs the new configuration, memoized tokens included (`401 CREDENTIALS_INVALID`). A controller that still runs the old configuration keeps trusting the provider until it is replaced.
