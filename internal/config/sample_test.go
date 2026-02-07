package config

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/viper"
)

func TestSampleYAMLLoadsAndValidates(t *testing.T) {
	t.Parallel()

	raw, err := SampleYAML(ModeAgent)
	if err != nil {
		t.Fatalf("sample yaml: %v", err)
	}
	if len(raw) == 0 {
		t.Fatal("expected non-empty yaml")
	}

	vp := viper.New()
	vp.SetConfigType("yaml")
	if err := vp.ReadConfig(bytes.NewReader(raw)); err != nil {
		t.Fatalf("viper read sample yaml: %v", err)
	}

	cfg, err := Load(ModeAgent, "", vp)
	if err != nil {
		t.Fatalf("load sample config: %v", err)
	}
	if !cfg.SQL.Enabled {
		t.Fatal("expected sample sql.enabled=true")
	}
	if !cfg.Consul.Enabled {
		t.Fatal("expected sample consul.enabled=true")
	}
}

func TestWriteSampleFileHonorsOverwrite(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "sample.yaml")

	if err := WriteSampleFile(path, ModeAgent, false); err != nil {
		t.Fatalf("first write sample file: %v", err)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read sample file: %v", err)
	}
	if !strings.Contains(string(raw), "cluster_name: db-store-1") {
		t.Fatalf("unexpected sample file content: %s", string(raw))
	}

	if err := WriteSampleFile(path, ModeAgent, false); err == nil {
		t.Fatal("expected overwrite error when file already exists")
	}

	if err := WriteSampleFile(path, ModeAgent, true); err != nil {
		t.Fatalf("overwrite sample file: %v", err)
	}
}
