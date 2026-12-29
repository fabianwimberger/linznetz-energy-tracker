---
icon: lucide/shield
---

# Security

The repository's [SECURITY.md](https://github.com/fabianwimberger/linznetz-energy-tracker/blob/main/SECURITY.md)
is the authoritative policy. Only the latest release on `main` is actively
supported with security updates. Report vulnerabilities privately as described
there, not in a public issue.

## Network exposure

The app has no built-in authentication; put it behind a reverse proxy with auth
before exposing it. [Production deployment](../guide/deployment.md) has a
Traefik override example.

Portal credentials (`LINZNETZ_USERNAME` and `LINZNETZ_PASSWORD`) live only in the
container's environment; they are not persisted to disk or the database. Use the
portal auto-fetch only with your own account and check the portal's terms of use
first; see [Configuration](../guide/configuration.md#auto-fetch-from-the-linznetz-portal).
