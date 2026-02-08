package modes

import (
	"testing"

	"github.com/joshdurbin/proxysql-agent/internal/config"
	agentmetrics "github.com/joshdurbin/proxysql-agent/internal/metrics"
	"github.com/joshdurbin/proxysql-agent/internal/proxysql/promotion"
	"github.com/rs/zerolog"
)

func TestBuildSQLDependencies(t *testing.T) {
	t.Parallel()

	cfg := config.Default(config.ModeAgent)
	cfg.SQL.Enabled = true
	cfg.SQL.DSN = "admin:admin@tcp(127.0.0.1:6032)/main"

	deps, err := buildSQLDependencies(cfg, zerolog.Nop(), agentmetrics.Global())
	if err != nil {
		t.Fatalf("build sql dependencies: %v", err)
	}
	if deps == nil {
		t.Fatal("expected dependencies")
	}
	if deps.Client == nil {
		t.Fatal("expected sql client")
	}
	if deps.TxRunner == nil {
		t.Fatal("expected tx runner")
	}
	if deps.PromotionManager == nil {
		t.Fatal("expected promotion manager")
	}
}

func TestBuildSQLDependenciesInvalidSQLConfig(t *testing.T) {
	t.Parallel()

	cfg := config.Default(config.ModeAgent)
	cfg.SQL.Enabled = true
	cfg.SQL.DSN = ""

	if _, err := buildSQLDependencies(cfg, zerolog.Nop(), agentmetrics.Global()); err == nil {
		t.Fatal("expected error for invalid sql config")
	}
}

func TestBuildPromotionConfig(t *testing.T) {
	t.Parallel()

	cfg := config.Default(config.ModeAgent)
	cfg.DryRun = true
	cfg.Promote.SaveToDisk = true
	cfg.Promote.Modules.MySQLUsers = config.PromotionModuleConfig{
		Enabled:       true,
		LoadToRuntime: false,
		SaveToDisk:    true,
	}

	got := buildPromotionConfig(cfg)

	if !got.DryRun {
		t.Fatal("expected dry-run enabled")
	}
	if !got.SaveToDisk {
		t.Fatal("expected global save-to-disk enabled")
	}
	usersPolicy := got.ModulePolicy(promotion.ModuleMySQLUsers)
	if usersPolicy.LoadToRuntime {
		t.Fatal("expected mysql_users load-to-runtime disabled")
	}
	if !usersPolicy.SaveToDisk {
		t.Fatal("expected mysql_users save-to-disk enabled")
	}
}
