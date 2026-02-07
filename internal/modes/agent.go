package modes

import (
	"context"

	"github.com/joshdurbin/proxysql-agent/internal/config"
	"github.com/rs/zerolog"
)

func RunAgent(ctx context.Context, cfg config.Config, logger zerolog.Logger) error {
	logger.Info().Msg("starting agent mode")
	return run(ctx, cfg, logger)
}
