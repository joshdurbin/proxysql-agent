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
