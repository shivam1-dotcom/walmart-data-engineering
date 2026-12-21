# Step 2 · Build the PostgreSQL source

[Source dictionary and ER diagram](data-dictionary.md) · [PostgreSQL DDL](../sql_source/ddl/001_retail.sql) · [Generator](../sql_source/seed/generate.py) · [Integration tests](../tests/test_postgres.py)

This step creates and checks a transactional retail database. It contains synthetic sales only. Use either the bundled Windows helper or a dedicated PostgreSQL database you control.

## Start the local Windows server

From the project root in VS Code PowerShell, use the virtual environment installed by [Step 1](step-01-setup.md).

```powershell
$py = ".\.venv\Scripts\python.exe"
& $py scripts/local_postgres.py start
& $py scripts/local_postgres.py status
```

The [local helper](../scripts/local_postgres.py) uses the Windows x64 [PostgreSQL binary archive](https://www.postgresql.org/download/windows/) distributed by [EDB](https://www.enterprisedb.com/download-postgresql-binaries). The first download is approximately 390 MB. It verifies a pinned SHA-256 checksum, extracts the required PostgreSQL components and initializes SCRAM password authentication. It does not install a Windows service.

| Setting | Local value |
| --- | --- |
| Host and port | `127.0.0.1:55432` |
| Database | `walmart` |
| Application role | `walmart_app`, owner of this database without cluster-wide admin privileges |
| Business schema | `retail` |
| Setup history | `walmart_setup.history`, separate from the five retail tables |
| Local application connection | `DATABASE_URL` in the ignored `.env` |
| Database files and log | `.local/postgres/data/` and `.local/postgres/server.log` |

The helper writes random credentials to local files under `.local/postgres/`. Protect that directory and `.env`. They are excluded from Git. An existing `DATABASE_URL` is preserved. A nonempty process environment variable takes precedence over `.env`.

## Use an existing PostgreSQL or Neon database

Skip the local helper when using a remote source. Choose a **dedicated empty database** where the deployment role can create schemas. For Neon, copy the provider's direct PostgreSQL connection string, including its TLS options, into the local `.env` file. Do not put passwords in shell history, the tracked template or GitHub.

```dotenv
DATABASE_URL=postgresql://USER:PASSWORD@HOST:5432/DATABASE?sslmode=require
```

The placeholder illustrates the format. Use your actual provider URL. Use a host and database name directly. Remote connections require `sslmode=require`, `verify-ca` or `verify-full`. Prefer `verify-full` with a trusted root. The integration suite uses disposable databases on the Windows instance or the [explicit loopback test server](testing.md), independent of this value. The example DDL, generator and validation queries target the fixed `retail` schema. `RETAIL_SOURCE_SCHEMA` selects an already compatible schema for the ingestion clients only.

## Create, populate and check the database

```powershell
$py = ".\.venv\Scripts\python.exe"
& $py -m sql_source init
& $py -m sql_source seed
& $py -m sql_source validate
```

1. **Initialize.** The migration runner applies numbered SQL scripts in order. It records each checksum and refuses silent edits to applied files. Use a new numbered migration for schema changes.
2. **Seed.** The generator builds 12 stores, 240 products, 2,000 customers and 20,000 orders with seed 42. It sends the rows through PostgreSQL `COPY`, loading dimensions first and then batches of up to 1,000 orders with their items. It synchronizes identity columns so future inserts get unused keys.
3. **Validate.** Seven [quality checks](../sql_source/validation/checks.sql) detect empty tables, missing or late parent rows, orders without items, invalid item history, gaps in line numbers, inconsistent amounts and invalid timestamps. Validation also returns a sales summary from the same read-only database snapshot.

A failed initial load rolls back, including the setup history entry. A transaction-level advisory lock serializes setup runs. Rerunning the same seed verifies the source and returns `"loaded": false`. Existing records are never replaced. A different configuration needs a fresh database.

For a smaller exercise on a new empty database after initialization, use this command in place of the default seed.

```powershell
& $py -m sql_source seed --customers 100 --orders 500 --year 2025 --seed 7
```

## Reconcile the baseline

The reference run uses each store's **local** calendar year 2025. Timestamps are stored as `timestamptz`. Some late December local purchases can fall in January in UTC. Use the store time zone when grouping by business date.

| Order status | Orders | Lines | Merchandise after discount | Included sales |
| --- | ---: | ---: | ---: | ---: |
| Completed | 18,806 | 76,089 | $829,283.04 | $829,283.04 |
| Cancelled | 394 | 1,707 | $18,287.57 | $0.00 |
| Returned | 786 | 3,103 | $35,038.87 | $0.00 |
| Pending | 14 | 52 | $442.88 | $0.00 |
| **Total** | **20,000** | **80,951** | **$883,052.36** | **$829,283.04** |

For the 110,339 units in completed orders, gross merchandise value of $851,477.70 less $22,194.66 in discounts yields $829,283.04. This metric excludes taxes, delivery charges and fully returned orders. The sample uses whole-order returns. It does not model partial returns.

Run [sales_summary.sql](../sql_source/validation/sales_summary.sql) in a PostgreSQL query editor, or use the validation command above. For an independent check, the following query reconstructs the total from quantities, checkout prices and discounts.

```sql
SELECT count(DISTINCT o.order_id) AS completed_orders,
       sum(i.quantity) AS units,
       sum(i.quantity * i.unit_price - i.discount_amount) AS sales_usd
FROM retail.orders AS o
JOIN retail.order_items AS i USING (order_id)
WHERE o.status = 'completed';
```

The synthetic generator weights weekends, holiday trading and common grocery purchases. It simulates in-store, pickup and delivery orders, ties purchases to home stores, and never uses cash for online orders. Names come from an isolated Faker instance and addresses use the reserved `example.invalid` domain. Prices use integer cents and decimal arithmetic. These assumptions illustrate data engineering decisions and make no claims about Walmart's actual performance.

## Practice incremental source changes

Keep the baseline unchanged until you have recorded its totals. The optional command below **writes to the configured source**. The automated integration suite exercises it separately in a disposable test database.

```powershell
& $py -m sql_source demo-change --batch-id demo_001
& $py -m sql_source demo-change --batch-id demo_001
& $py -m sql_source validate
```

The first run toggles membership for customer 1, increases product 1's catalog price by $0.25 and adds a completed order with one line of two units. The second run returns `"replayed": true` and makes no further changes. Earlier sales retain their original price. Use a new batch ID only when you want another change.

Each source table has a composite index on `(updated_at, primary_key)`. A trigger advances the row's timestamp on updates and rejects edits to `created_at`. The following source-side example reads a page ordered by timestamp and item ID. Replace the example cursor with the last pair from a prior page.

```sql
SELECT order_item_id, order_id, quantity, line_total, updated_at
FROM retail.order_items
WHERE (updated_at, order_item_id) > (TIMESTAMPTZ '2025-01-01 00:00:00+00', 0)
ORDER BY updated_at, order_item_id
LIMIT 100;
```

A timestamp cursor handles ties when paired with a unique key. It cannot report physical deletes, recover every intermediate row version or guarantee commit order across overlapping transactions. For later ingestion, plan a bounded lookback with idempotent writes. Capture removals with explicit status changes or a separate change log.

## Test and shut down

```powershell
$env:WALMART_TEST_LOCAL = "1"
try {
    & $py -m pytest -q tests/test_setup.py tests/test_generator.py tests/test_postgres.py
} finally {
    Remove-Item Env:WALMART_TEST_LOCAL
}
.\.venv\Scripts\ruff.exe check sql_source scripts tests
& $py scripts/local_postgres.py stop
```

The integration fixture creates a randomly named database, rolls back each test and removes the database after the module. Tests include a second full 20,000-order load. Without the local test flag, database tests skip. See [Step 3](step-03-bronze.md) for ingestion and [testing](testing.md) for end-to-end coverage.

Stopping the local process preserves the database. Run `start` to resume. If the port is occupied, review the server log and identify the conflicting service before taking any action. Never delete the data directory to resolve a connection error.
