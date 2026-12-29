---
icon: lucide/settings
---

# Configuration

Environment variables; for Compose, copy `.env.example` to `.env`. The defaults
work for a local deployment.

| Variable                 | Default           | Purpose                                                       |
| ------------------------ | ----------------- | ------------------------------------------------------------- |
| `PORT`                   | `8000`            | Host port for the web UI                                      |
| `TZ`                     | `Europe/Vienna`   | Container timezone                                            |
| `DATA_DIR`               | `/app/data`       | Directory for SQLite database and upload staging              |
| `DATABASE_URL`           | derived           | SQLAlchemy async URL (override to use a custom path)          |
| `STATIC_DIR`             | `/app/static`     | Directory served at `/static`                                 |
| `CORS_ORIGINS`           | `*`               | Comma-separated allowed origins                               |
| `LINZNETZ_USERNAME`      | unset             | Portal username; enables the "Fetch latest" button if set     |
| `LINZNETZ_PASSWORD`      | unset             | Portal password; required alongside `LINZNETZ_USERNAME`       |
| `LINZNETZ_LOOKBACK_DAYS` | `7`               | How many past days the fetch button checks for missing data   |

## Auto-fetch from the LinzNetz portal

If `LINZNETZ_USERNAME` and `LINZNETZ_PASSWORD` are set, the UI shows a
**Fetch latest from LinzNetz** button. It logs into the portal and
downloads quarter-hour CSVs for any day in the last `LINZNETZ_LOOKBACK_DAYS`
that doesn't yet have all its quarter-hour slots in the database, then
imports them. The portal often pushes partial days; those get re-fetched
on subsequent presses until complete. Days the portal hasn't published
yet are reported as skipped.

Use the button only with your own account: automated access may violate the
portal's terms of use, so check them before enabling it. A press makes one
request per missing day, and the API accepts at most 50 requests per hour from
one address, shared with CSV uploads.

Credentials live only in the container's environment; they are not
persisted to disk or the database.
