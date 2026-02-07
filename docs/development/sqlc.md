# sqlc Generation

Generate typed query code with:

```bash
./scripts/generate-sqlc.sh
```

The script resolves sqlc in this order:
1. `SQLC_BIN` environment variable.
2. `sqlc` in `PATH`.
3. `/tmp/sqlc` (useful when the binary is downloaded ad-hoc and not installed into shell `PATH`).

Configuration file: `sqlc.yaml`  
Schema snapshot: `db/sqlc/schema/proxysql.sql`  
Queries: `db/sqlc/queries/*.sql`  
Generated output: `internal/proxysql/sqlc`

