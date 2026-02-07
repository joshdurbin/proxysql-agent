package consul

import (
	"strings"
	"testing"
)

func TestParseDBServiceMetadataValid(t *testing.T) {
	t.Parallel()

	serviceMeta := map[string]string{
		"cluster":              "db-store-1",
		"weight":               "120",
		"max_connections":      "800",
		"max_replication_lag":  "4",
		"check_type":           "read_only",
		"max_writers_in_group": "2",
		"use_ssl":              "true",
		"maintenance_mode":     "false",
		"status":               "ONLINE",
		"role_preference":      "reader",
		"capacity_class":       "large",
		"zone":                 "us-east-1a",
	}

	meta, err := ParseDBServiceMetadata(serviceMeta, map[string]string{})
	if err != nil {
		t.Fatalf("parse metadata: %v", err)
	}

	if got, want := meta.Cluster, "db-store-1"; got != want {
		t.Fatalf("cluster mismatch: got %q want %q", got, want)
	}
	if got, want := meta.Weight, 120; got != want {
		t.Fatalf("weight mismatch: got %d want %d", got, want)
	}
	if got, want := meta.MaxConnections, 800; got != want {
		t.Fatalf("max_connections mismatch: got %d want %d", got, want)
	}
	if got, want := meta.MaxReplicationLag, 4; got != want {
		t.Fatalf("max_replication_lag mismatch: got %d want %d", got, want)
	}
	if got, want := meta.MaxWritersInGroup, 2; got != want {
		t.Fatalf("max_writers_in_group mismatch: got %d want %d", got, want)
	}
	if !meta.UseSSL {
		t.Fatal("expected use_ssl=true")
	}
}

func TestParseDBServiceMetadataNodeFallback(t *testing.T) {
	t.Parallel()

	nodeMeta := map[string]string{
		"cluster":             "db-store-1",
		"weight":              "100",
		"max_connections":     "500",
		"max_replication_lag": "3",
	}

	meta, err := ParseDBServiceMetadata(map[string]string{}, nodeMeta)
	if err != nil {
		t.Fatalf("parse metadata: %v", err)
	}
	if got, want := meta.Cluster, "db-store-1"; got != want {
		t.Fatalf("cluster mismatch: got %q want %q", got, want)
	}
	if got, want := meta.CheckType, "read_only"; got != want {
		t.Fatalf("default check_type mismatch: got %q want %q", got, want)
	}
	if got, want := meta.MaxWritersInGroup, 1; got != want {
		t.Fatalf("default max_writers_in_group mismatch: got %d want %d", got, want)
	}
}

func TestParseDBServiceMetadataMissingRequired(t *testing.T) {
	t.Parallel()

	_, err := ParseDBServiceMetadata(map[string]string{}, map[string]string{})
	if err == nil {
		t.Fatal("expected error")
	}
	msg := err.Error()
	for _, expected := range []string{"cluster", "weight", "max_connections", "max_replication_lag"} {
		if !strings.Contains(msg, expected) {
			t.Fatalf("expected error to mention %q: %v", expected, err)
		}
	}
}

func TestParseDBServiceMetadataInvalidCheckType(t *testing.T) {
	t.Parallel()

	meta := map[string]string{
		"cluster":             "db-store-1",
		"weight":              "100",
		"max_connections":     "500",
		"max_replication_lag": "3",
		"check_type":          "invalid-value",
	}

	_, err := ParseDBServiceMetadata(meta, map[string]string{})
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "invalid check_type") {
		t.Fatalf("unexpected error: %v", err)
	}
}
