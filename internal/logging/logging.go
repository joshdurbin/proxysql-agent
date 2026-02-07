package logging

import (
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/rs/zerolog"
)

func New(level, mode string) (zerolog.Logger, error) {
	parsedLevel, err := zerolog.ParseLevel(strings.TrimSpace(strings.ToLower(level)))
	if err != nil {
		return zerolog.Logger{}, fmt.Errorf("invalid log level %q: %w", level, err)
	}

	zerolog.TimeFieldFormat = time.RFC3339Nano

	logger := zerolog.New(os.Stdout).
		With().
		Timestamp().
		Str("mode", mode).
		Logger().
		Level(parsedLevel)

	return logger, nil
}
