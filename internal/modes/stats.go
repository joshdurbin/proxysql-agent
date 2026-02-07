package modes

import (
	"context"

	"github.com/joshdurbin/proxysql-agent/internal/config"
	"github.com/rs/zerolog"
)

func RunStats(ctx context.Context, cfg config.Config, logger zerolog.Logger) error {
	logger.Info().Msg("starting stats mode")
	return run(ctx, cfg, logger)
}
