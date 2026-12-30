---
icon: lucide/server
---

# Production deployment

The app has no login. Before it is reachable from the internet, put it behind a reverse proxy that asks for one, such as an OIDC proxy or basic auth, or use a VPN such as Tailscale.

```mermaid
flowchart TB
  B([Browser]):::ext -->|HTTPS| P
  P[Reverse proxy<br/>TLS and login] --> A
  A[LinzNetz Energy Tracker<br/>port 8000, not published] --> D
  D[(energy_data volume)]:::store
  classDef ext stroke:#868d86,stroke-dasharray:4 3
  classDef store fill:#c9822426,stroke:#c98224
```

## Traefik example

Put your changes in `docker-compose.override.yml`. Git ignores this file, so updates do not overwrite it.

```yaml title="docker-compose.override.yml"
services:
  app:
    ports: !reset [] # (1)!
    labels:
      - traefik.enable=true
      - traefik.http.routers.energy.rule=Host(`energy.example.com`)
      - traefik.http.routers.energy.tls.certresolver=letsencrypt # (2)!
    networks:
      - reverse-proxy
    environment:
      CORS_ORIGINS: https://energy.example.com

networks:
  reverse-proxy:
    external: true
```

1.  Stops publishing port 8000, so nobody can bypass the proxy.
2.  The name of the certificate resolver in your Traefik setup.

!!! warning "This example adds TLS, not a login"

    Add your auth middleware to the router as well.
