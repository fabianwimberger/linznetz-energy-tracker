---
icon: lucide/settings
---

# Configuration

The defaults work for a local setup. With Docker Compose, put changes in a `.env` file next to `docker-compose.yml`.

## General

| Variable | Default | What it does |
|---|---|---|
| `PORT` | `8000` | Port on the host |
| `TZ` | `Europe/Vienna` | Time zone of the container |
| `CORS_ORIGINS` | `*` | Origins allowed to call the API |

## Portal fetch

```bash title=".env"
LINZNETZ_USERNAME=you@example.com
LINZNETZ_PASSWORD=... # (1)!
LINZNETZ_LOOKBACK_DAYS=7 # (2)!
```

1.  Stays in the container's environment. It is not written to the database.
2.  How many past days are checked for missing data.

!!! warning "Use your own account only"

    Automated access may violate the portal's terms of use. Check them before you enable this.

Each press sends one request per missing day. The API accepts at most 50 fetches and uploads per hour from one address.
