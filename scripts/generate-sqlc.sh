#!/usr/bin/env sh
set -eu

if [ -n "${SQLC_BIN:-}" ]; then
  exec "${SQLC_BIN}" generate
fi

if command -v sqlc >/dev/null 2>&1; then
  exec sqlc generate
fi

if [ -x /tmp/sqlc ]; then
  exec /tmp/sqlc generate
fi

echo "sqlc not found in PATH and /tmp/sqlc is missing." >&2
echo "Set SQLC_BIN=/absolute/path/to/sqlc and re-run." >&2
exit 1
