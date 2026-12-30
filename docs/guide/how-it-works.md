---
icon: lucide/workflow
---

# How it works

Every reading takes the same path, whether you upload a file or fetch it from the portal.

```mermaid
flowchart TB
  U([CSV upload]):::ext --> I
  F([Portal fetch]):::ext --> I
  I[Import<br/>detect format, skip known files] --> DB
  DB[(SQLite<br/>readings and daily totals)]:::store --> A
  A[Aggregate<br/>average and forecast] --> C([Charts]):::out
  DB --> X([CSV export]):::out
  classDef ext stroke:#868d86,stroke-dasharray:4 3
  classDef store fill:#c9822426,stroke:#c98224
  classDef out fill:#c9822466,stroke:#c98224
```

1.  **Import.** The file's SHA-256 hash is compared with earlier imports, so the same export never counts twice.
2.  **Store.** 15-minute readings are kept as they are and summed into daily totals.
3.  **Aggregate.** Weekly, monthly and yearly views are built from the daily totals.

## Fetching from the portal

```mermaid
sequenceDiagram
  actor You
  participant App
  participant Portal as LinzNetz portal
  You->>App: Fetch latest
  App->>App: Find days with missing readings
  App->>Portal: Log in
  loop Each missing day
    App->>Portal: Request the CSV
    Portal-->>App: 15-minute readings
  end
  App-->>You: Imported and skipped days
```

Days that are only partly published are fetched again next time, until they are complete.
