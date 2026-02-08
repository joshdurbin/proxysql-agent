package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/joshdurbin/proxysql-agent/internal/config"
	"github.com/joshdurbin/proxysql-agent/internal/logging"
	"github.com/joshdurbin/proxysql-agent/internal/modes"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := newRootCommand(ctx).Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func newRootCommand(ctx context.Context) *cobra.Command {
	var configPath string

	root := &cobra.Command{
		Use:           "proxysql-agent",
		Short:         "ProxySQL agent",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.PersistentFlags().StringVar(&configPath, "config", "", "Path to YAML config file")

	root.AddCommand(newModeCommand(ctx, config.ModeAgent, &configPath))
	root.AddCommand(newModeCommand(ctx, config.ModeStats, &configPath))
	root.AddCommand(newValidateConfigCommand(&configPath))
	root.AddCommand(newDryRunCommand(&configPath))
	root.AddCommand(newSampleConfigCommand())

	return root
}

func newModeCommand(ctx context.Context, mode config.Mode, configPath *string) *cobra.Command {
	cmd := &cobra.Command{
		Use:   string(mode),
		Short: fmt.Sprintf("Run %s mode", mode),
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := loadConfigForCommand(mode, strings.TrimSpace(*configPath))
			if err != nil {
				return err
			}

			logger, err := logging.New(cfg.LogLevel, string(cfg.Mode))
			if err != nil {
				return err
			}
			logger.Info().Any("config", cfg.Redacted()).Msg("configuration loaded")

			switch mode {
			case config.ModeAgent:
				return modes.RunAgent(ctx, cfg, logger)
			case config.ModeStats:
				return modes.RunStats(ctx, cfg, logger)
			default:
				return fmt.Errorf("unsupported mode: %s", mode)
			}
		},
	}

	return cmd
}

func newValidateConfigCommand(configPath *string) *cobra.Command {
	var modeRaw string

	cmd := &cobra.Command{
		Use:   "validate-config",
		Short: "Validate effective configuration",
		RunE: func(cmd *cobra.Command, _ []string) error {
			mode, err := config.ParseMode(modeRaw)
			if err != nil {
				return err
			}

			cfg, err := loadConfigForCommand(mode, strings.TrimSpace(*configPath))
			if err != nil {
				return err
			}

			encoded, err := json.MarshalIndent(cfg.Redacted(), "", "  ")
			if err != nil {
				return err
			}

			fmt.Println("configuration valid")
			fmt.Println(string(encoded))
			return nil
		},
	}

	cmd.Flags().StringVar(&modeRaw, "mode", string(config.ModeAgent), "mode to validate: agent or stats")
	return cmd
}

func newDryRunCommand(configPath *string) *cobra.Command {
	var modeRaw string

	cmd := &cobra.Command{
		Use:   "dry-run",
		Short: "Load and print effective configuration without starting services",
		RunE: func(cmd *cobra.Command, _ []string) error {
			mode, err := config.ParseMode(modeRaw)
			if err != nil {
				return err
			}

			cfg, err := loadConfigForCommand(mode, strings.TrimSpace(*configPath))
			if err != nil {
				return err
			}

			logger, err := logging.New(cfg.LogLevel, string(cfg.Mode))
			if err != nil {
				return err
			}
			logger.Info().Any("config", cfg.Redacted()).Msg("dry-run configuration loaded")
			return nil
		},
	}

	cmd.Flags().StringVar(&modeRaw, "mode", string(config.ModeAgent), "mode to dry-run: agent or stats")
	return cmd
}

func newSampleConfigCommand() *cobra.Command {
	var modeRaw string
	var outputPath string
	var overwrite bool

	cmd := &cobra.Command{
		Use:   "sample-config",
		Short: "Write a sample configuration file to disk",
		RunE: func(_ *cobra.Command, _ []string) error {
			mode, err := config.ParseMode(modeRaw)
			if err != nil {
				return err
			}

			outputPath = strings.TrimSpace(outputPath)
			if outputPath == "" {
				return errors.New("output path cannot be empty")
			}

			if err := config.WriteSampleFile(outputPath, mode, overwrite); err != nil {
				return err
			}

			fmt.Printf("sample config written to %s\n", outputPath)
			return nil
		},
	}

	cmd.Flags().StringVar(&modeRaw, "mode", string(config.ModeAgent), "mode to generate sample for: agent or stats")
	cmd.Flags().StringVar(&outputPath, "output", "proxysql-agent.sample.yaml", "output path for sample YAML file")
	cmd.Flags().BoolVar(&overwrite, "overwrite", false, "overwrite output file if it already exists")
	return cmd
}

func loadConfigForCommand(mode config.Mode, configPath string) (config.Config, error) {
	vp := viper.New()
	vp.SetEnvPrefix("PROXYSQL_AGENT")
	vp.SetEnvKeyReplacer(strings.NewReplacer(".", "_", "-", "_"))
	vp.AutomaticEnv()

	if configPath != "" {
		vp.SetConfigFile(configPath)
		if err := vp.ReadInConfig(); err != nil {
			return config.Config{}, fmt.Errorf("read config file %q: %w", configPath, err)
		}
	}

	cfg, err := config.Load(mode, configPath, vp)
	if err != nil {
		return config.Config{}, err
	}
	return cfg, nil
}
