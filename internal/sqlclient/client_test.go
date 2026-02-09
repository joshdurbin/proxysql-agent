package sqlclient

import (
	"strings"
	"testing"
)

func TestNormalizeMySQLDSNAddsInterpolateParams(t *testing.T) {
	t.Parallel()

	dsn := "agentadmin:agentadminpass@tcp(proxysql:6032)/main?parseTime=true"
	normalized := normalizeMySQLDSN(dsn)

	if !strings.Contains(normalized, "interpolateParams=true") {
		t.Fatalf("expected interpolateParams=true in normalized dsn, got %q", normalized)
	}
}

func TestNormalizeMySQLDSNLeavesInvalidDSNUnchanged(t *testing.T) {
	t.Parallel()

	dsn := "not a dsn"
	normalized := normalizeMySQLDSN(dsn)
	if normalized != dsn {
		t.Fatalf("expected invalid dsn to remain unchanged, got %q", normalized)
	}
}

