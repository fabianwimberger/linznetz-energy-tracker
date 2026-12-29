---
icon: lucide/workflow
---

# How it works

```mermaid
flowchart LR
    U[CSV upload] --> I[Import<br/>SHA-256 dedupe]
    F[LinzNetz portal fetch<br/>optional] --> I
    I --> DB[(SQLite<br/>readings + daily summary)]
    DB --> A[Aggregation<br/>moving average, forecast]
    A --> C[Charts]
```

Each file is hashed on import, so uploading the same export twice is a no-op.
Quarter-hourly readings are stored as-is and rolled up into a daily summary
table that the daily, weekly, monthly, and yearly views read from.

The optional **Fetch latest from LinzNetz** button downloads missing
quarter-hourly CSVs from the portal and runs them through the same import path.
See [Auto-fetch from the LinzNetz portal](configuration.md#auto-fetch-from-the-linznetz-portal).

## Views and exports

- Quarter-hourly raw view with the average daily load pattern overlaid
- Daily, weekly, monthly and yearly aggregations with moving averages
- Simple linear forecast for the current week, month or year
- CSV export of quarter-hourly or daily data, re-importable as-is

Accepted formats and export parameters are documented in
[CSV format](../help/csv-format.md).
