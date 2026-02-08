package mysqlsource

import (
	"strings"
	"testing"
)

func TestBuildDSNTemplateFromTemplate(t *testing.T) {
	t.Parallel()

	template, enabled, err := BuildDSNTemplate(ConnectionConfig{
		DSNTemplate: "agent:pass@tcp(%s:%d)/mysql",
	})
	if err != nil {
		t.Fatalf("build dsn template: %v", err)
	}
	if !enabled {
		t.Fatal("expected enabled=true")
	}
	if got, want := template, "agent:pass@tcp(%s:%d)/mysql"; got != want {
		t.Fatalf("template mismatch: got %q want %q", got, want)
	}
}

func TestBuildDSNTemplateFromCredentials(t *testing.T) {
	t.Parallel()

	template, enabled, err := BuildDSNTemplate(ConnectionConfig{
		Username: "agent",
		Password: "secret",
		Database: "mysql",
	})
	if err != nil {
		t.Fatalf("build dsn template: %v", err)
	}
	if !enabled {
		t.Fatal("expected enabled=true")
	}
	if !strings.Contains(template, "agent:secret@tcp(%s:%d)/mysql") {
		t.Fatalf("unexpected template: %q", template)
	}
}

func TestBuildDSNTemplateDisabledWhenEmpty(t *testing.T) {
	t.Parallel()

	template, enabled, err := BuildDSNTemplate(ConnectionConfig{})
	if err != nil {
		t.Fatalf("build dsn template: %v", err)
	}
	if enabled {
		t.Fatal("expected enabled=false")
	}
	if template != "" {
		t.Fatalf("unexpected template: %q", template)
	}
}

func TestBuildDSNTemplateRejectsMissingPassword(t *testing.T) {
	t.Parallel()

	_, _, err := BuildDSNTemplate(ConnectionConfig{
		Username: "agent",
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "username and password") {
		t.Fatalf("unexpected error: %v", err)
	}
}
