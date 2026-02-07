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
)

const usage = `proxysql-agent

Usage:
  proxysql-agent <command> [flags]

Commands:
  agent             Run reconciliation/control-plane mode
  stats             Run stats/observability mode (read-only)
  validate-config   Validate effective configuration
  dry-run           Load config and log effective settings without starting services
  help              Show this help
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New(usage)
	}

	switch args[0] {
	case "agent":
		return runMode(ctx, config.ModeAgent, args[1:])
	case "stats":
		return runMode(ctx, config.ModeStats, args[1:])
	case "validate-config":
		return runValidate(args[1:])
	case "dry-run":
		return runDryRun(args[1:])
	case "help", "-h", "--help":
		fmt.Print(usage)
		return nil
	default:
		return fmt.Errorf("unknown command %q\n\n%s", args[0], usage)
	}
}

func runMode(ctx context.Context, mode config.Mode, args []string) error {
	cfg, err := config.Load(mode, args)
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
}

func runValidate(args []string) error {
	mode, remaining, err := parseModeFlag(args)
	if err != nil {
		return err
	}

	cfg, err := config.Load(mode, remaining)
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
}

func runDryRun(args []string) error {
	mode, remaining, err := parseModeFlag(args)
	if err != nil {
		return err
	}

	cfg, err := config.Load(mode, remaining)
	if err != nil {
		return err
	}

	logger, err := logging.New(cfg.LogLevel, string(cfg.Mode))
	if err != nil {
		return err
	}

	logger.Info().Any("config", cfg.Redacted()).Msg("dry-run configuration loaded")
	return nil
}

func parseModeFlag(args []string) (config.Mode, []string, error) {
	mode := config.ModeAgent
	remaining := make([]string, 0, len(args))

	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch {
		case arg == "--mode":
			if i+1 >= len(args) {
				return "", nil, errors.New("--mode requires a value")
			}
			parsed, err := config.ParseMode(args[i+1])
			if err != nil {
				return "", nil, err
			}
			mode = parsed
			i++
		case strings.HasPrefix(arg, "--mode="):
			value := strings.TrimSpace(strings.TrimPrefix(arg, "--mode="))
			parsed, err := config.ParseMode(value)
			if err != nil {
				return "", nil, err
			}
			mode = parsed
		default:
			remaining = append(remaining, arg)
		}
	}

	return mode, remaining, nil
}
