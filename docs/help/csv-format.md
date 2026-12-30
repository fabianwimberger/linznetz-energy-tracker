---
icon: lucide/table
---

# CSV format

The importer recognises two formats by their header line. Numbers use a decimal comma. The separator can be `;`, `,` or a tab.

=== "15-minute readings"

    ```csv
    Datum von;Datum bis;Energiemenge in kWh
    01.01.2025 00:00;01.01.2025 00:15;0,123
    ```

=== "Daily totals"

    ```csv
    Datum;Energiemenge in kWh
    01.01.2025;12,345
    ```

## Export

The **Export** buttons in the side panel download your data in the same two formats, so you can import it into a new installation.

For scripts, use `GET /api/export`:

```bash
curl -o 2025.csv "http://localhost:8000/api/export?granularity=daily&from=2025-01-01&to=2025-12-31"
```

| Parameter | Values | Description |
|---|---|---|
| `granularity` | `raw` (default), `daily` | 15-minute readings or daily totals |
| `from`, `to` | `YYYY-MM-DD` | Date range, both days included. Optional |
