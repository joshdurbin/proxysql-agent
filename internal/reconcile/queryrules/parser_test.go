package queryrules

import (
	"strings"
	"testing"

	consulwatch "github.com/joshdurbin/proxysql-agent/internal/consul"
)

func TestParseKVPoliciesDeterministicAndCollisionSafe(t *testing.T) {
	t.Parallel()

	pairs := []consulwatch.KVPair{
		{
			Key: "proxysql/query-rules/by-db-cluster/rule-a",
			Value: []byte(`
id: "shared-id"
active: true
match_digest: "^SELECT 1"
destination_hostgroup: 2
cache_ttl: 5000
apply: true
comment: "rule a"
`),
		},
		{
			Key: "proxysql/query-rules/by-db-cluster/rule-b",
			Value: []byte(`
id: "shared-id"
active: true
digest: "0xABCDEF"
destination_hostgroup: 4
apply: true
comment: "rule b"
`),
		},
	}

	first, err := ParseKVPolicies("proxysql/query-rules/by-db-cluster", "db-store-1", pairs)
	if err != nil {
		t.Fatalf("parse first: %v", err)
	}
	second, err := ParseKVPolicies("proxysql/query-rules/by-db-cluster", "db-store-1", pairs)
	if err != nil {
		t.Fatalf("parse second: %v", err)
	}

	if len(first.Rules) != 2 {
		t.Fatalf("expected 2 rules, got %d", len(first.Rules))
	}
	if len(second.Rules) != 2 {
		t.Fatalf("expected 2 rules in second parse, got %d", len(second.Rules))
	}

	if first.Rules[0].RuleID == first.Rules[1].RuleID {
		t.Fatal("expected unique rule ids after collision resolution")
	}
	if first.Rules[0].RuleID != second.Rules[0].RuleID || first.Rules[1].RuleID != second.Rules[1].RuleID {
		t.Fatal("expected deterministic rule ids across parses")
	}
	if !strings.HasPrefix(first.Rules[0].Comment, managedCommentPrefix) {
		t.Fatalf("expected managed comment prefix, got %q", first.Rules[0].Comment)
	}
}

func TestParseKVPoliciesRejectsInvalidSelector(t *testing.T) {
	t.Parallel()

	pairs := []consulwatch.KVPair{
		{
			Key:   "proxysql/query-rules/by-db-cluster/bad",
			Value: []byte("active: true"),
		},
	}

	_, err := ParseKVPolicies("proxysql/query-rules/by-db-cluster", "db-store-1", pairs)
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "must set at least one") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestParseKVPoliciesPrefersClusterScopedKeysWhenPresent(t *testing.T) {
	t.Parallel()

	pairs := []consulwatch.KVPair{
		{
			Key: "proxysql/query-rules/by-db-cluster/db-store-1/rule-a",
			Value: []byte(`
active: true
match_digest: "^SELECT 1"
destination_hostgroup: 2
apply: true
`),
		},
		{
			Key: "proxysql/query-rules/by-db-cluster/db-store-2/rule-b",
			Value: []byte(`
active: true
match_digest: "^SELECT 2"
destination_hostgroup: 4
apply: true
`),
		},
		{
			Key: "proxysql/query-rules/by-db-cluster/legacy-flat",
			Value: []byte(`
active: true
match_digest: "^SELECT 3"
destination_hostgroup: 6
apply: true
`),
		},
	}

	desired, err := ParseKVPolicies("proxysql/query-rules/by-db-cluster", "db-store-1", pairs)
	if err != nil {
		t.Fatalf("parse query rules: %v", err)
	}
	if got, want := len(desired.Rules), 1; got != want {
		t.Fatalf("rule count mismatch: got %d want %d", got, want)
	}
	if got, want := desired.Rules[0].DestinationHostgroup.Int32, int32(2); got != want {
		t.Fatalf("destination hostgroup mismatch: got %d want %d", got, want)
	}
	if !strings.Contains(desired.Rules[0].Comment, "db-store-1/rule-a") {
		t.Fatalf("unexpected managed comment: %q", desired.Rules[0].Comment)
	}
}
