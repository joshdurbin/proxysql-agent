package sqlclient

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	mysql "github.com/go-sql-driver/mysql"
	"github.com/rs/zerolog"
)

var ErrNotConnected = errors.New("sql client is not connected")

type RetryConfig struct {
	MaxRetries     int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	Jitter         time.Duration
	PingInterval   time.Duration
}

type Config struct {
	Driver           string
	DSN              string
	MaxOpenConns     int
	MaxIdleConns     int
	ConnMaxLifetime  time.Duration
	OperationTimeout time.Duration
	Retry            RetryConfig
	Observer         Observer
}

type Observer interface {
	ObserveSQLOperation(operation string, duration time.Duration, success bool)
	SetSQLConnectionStatus(connected bool)
}

// Service defines the SQL client contract used by runtime composition and reconciler layers.
type Service interface {
	Start(ctx context.Context)
	Connected() bool
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	WithTx(ctx context.Context, operation string, fn func(context.Context, *sql.Tx) error) error
	Close() error
}

func (c Config) Validate() error {
	if strings.TrimSpace(c.Driver) == "" {
		return errors.New("sql driver cannot be empty")
	}
	if strings.TrimSpace(c.DSN) == "" {
		return errors.New("sql dsn cannot be empty")
	}
	if c.MaxOpenConns < 0 || c.MaxIdleConns < 0 {
		return errors.New("sql connection counts cannot be negative")
	}
	if c.ConnMaxLifetime < 0 {
		return errors.New("sql conn max lifetime cannot be negative")
	}
	if c.OperationTimeout <= 0 {
		return errors.New("sql operation timeout must be greater than zero")
	}
	if c.Retry.MaxRetries < 0 {
		return errors.New("sql max retries cannot be negative")
	}
	if c.Retry.InitialBackoff <= 0 || c.Retry.MaxBackoff <= 0 || c.Retry.PingInterval <= 0 {
		return errors.New("sql retry/ping durations must be greater than zero")
	}
	if c.Retry.MaxBackoff < c.Retry.InitialBackoff {
		return errors.New("sql max backoff cannot be less than initial backoff")
	}
	if c.Retry.Jitter < 0 {
		return errors.New("sql jitter cannot be negative")
	}
	return nil
}

type Client struct {
	cfg       Config
	logger    zerolog.Logger
	rand      *rand.Rand
	mu        sync.RWMutex
	db        *sql.DB
	connected atomic.Bool
	started   atomic.Bool
}

var _ Service = (*Client)(nil)

func New(cfg Config, logger zerolog.Logger) (*Client, error) {
	cfg = normalizeConfig(cfg)

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return &Client{
		cfg:    cfg,
		logger: logger,
		rand:   rand.New(rand.NewSource(time.Now().UnixNano())),
	}, nil
}

func (c *Client) Start(ctx context.Context) {
	if !c.started.CompareAndSwap(false, true) {
		return
	}
	go c.supervise(ctx)
}

func (c *Client) Connected() bool {
	return c.connected.Load()
}

func (c *Client) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	var result sql.Result
	err := c.withRetry(ctx, "exec", func(runCtx context.Context, db *sql.DB) error {
		opCtx, cancel := context.WithTimeout(runCtx, c.cfg.OperationTimeout)
		defer cancel()
		var err error
		result, err = db.ExecContext(opCtx, query, args...)
		return err
	})
	return result, err
}

func (c *Client) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	var rows *sql.Rows
	err := c.withRetry(ctx, "query", func(runCtx context.Context, db *sql.DB) error {
		opCtx, cancel := context.WithTimeout(runCtx, c.cfg.OperationTimeout)
		defer cancel()
		var err error
		rows, err = db.QueryContext(opCtx, query, args...)
		return err
	})
	return rows, err
}

// WithTx runs fn in a SQL transaction and retries on transient failures using the same retry policy as other SQL operations.
func (c *Client) WithTx(ctx context.Context, operation string, fn func(context.Context, *sql.Tx) error) error {
	opName := "tx"
	if strings.TrimSpace(operation) != "" {
		opName = "tx:" + strings.TrimSpace(operation)
	}

	return c.withRetry(ctx, opName, func(runCtx context.Context, db *sql.DB) error {
		opCtx, cancel := context.WithTimeout(runCtx, c.cfg.OperationTimeout)
		defer cancel()

		tx, err := db.BeginTx(opCtx, nil)
		if err != nil {
			return err
		}

		committed := false
		defer func() {
			if !committed {
				_ = tx.Rollback()
			}
		}()

		if err := fn(opCtx, tx); err != nil {
			return err
		}
		if err := opCtx.Err(); err != nil {
			return err
		}

		if err := tx.Commit(); err != nil {
			return err
		}
		committed = true
		return nil
	})
}

func (c *Client) Close() error {
	return c.closeDB()
}

func (c *Client) supervise(ctx context.Context) {
	backoff := c.cfg.Retry.InitialBackoff
	pingTicker := time.NewTicker(c.cfg.Retry.PingInterval)
	defer pingTicker.Stop()
	defer func() {
		if err := c.closeDB(); err != nil {
			c.logger.Warn().Err(err).Msg("sql close failed during shutdown")
		}
	}()

	for {
		if ctx.Err() != nil {
			return
		}

		if !c.Connected() {
			if err := c.connectOnce(ctx); err != nil {
				wait := c.withJitter(backoff)
				c.logger.Warn().Err(err).Dur("retry_in", wait).Msg("sql connect failed; retrying")
				if !sleepContext(ctx, wait) {
					return
				}
				backoff = nextBackoff(backoff, c.cfg.Retry.MaxBackoff)
				continue
			}
			backoff = c.cfg.Retry.InitialBackoff
			c.logger.Info().Msg("sql connection established")
		}

		select {
		case <-ctx.Done():
			return
		case <-pingTicker.C:
			if err := c.ping(ctx); err != nil {
				c.logger.Warn().Err(err).Msg("sql ping failed; forcing reconnect")
				c.markDisconnected(err)
			}
		}
	}
}

func (c *Client) connectOnce(ctx context.Context) error {
	started := time.Now()
	success := false
	defer func() {
		c.observeOperation("connect", time.Since(started), success)
	}()

	db, err := sql.Open(c.cfg.Driver, c.cfg.DSN)
	if err != nil {
		return err
	}

	db.SetMaxOpenConns(c.cfg.MaxOpenConns)
	db.SetMaxIdleConns(c.cfg.MaxIdleConns)
	db.SetConnMaxLifetime(c.cfg.ConnMaxLifetime)

	pingCtx, cancel := context.WithTimeout(ctx, c.cfg.OperationTimeout)
	defer cancel()

	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return err
	}

	c.mu.Lock()
	previous := c.db
	c.db = db
	c.connected.Store(true)
	c.mu.Unlock()
	c.setConnectionStatus(true)

	if previous != nil {
		_ = previous.Close()
	}

	success = true
	return nil
}

func (c *Client) ping(ctx context.Context) error {
	started := time.Now()
	success := false
	defer func() {
		c.observeOperation("ping", time.Since(started), success)
	}()

	db, err := c.getDB()
	if err != nil {
		return err
	}

	pingCtx, cancel := context.WithTimeout(ctx, c.cfg.OperationTimeout)
	defer cancel()
	err = db.PingContext(pingCtx)
	if err == nil {
		success = true
	}
	return err
}

func (c *Client) getDB() (*sql.DB, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.db == nil || !c.connected.Load() {
		return nil, ErrNotConnected
	}
	return c.db, nil
}

func (c *Client) ensureDB(ctx context.Context) (*sql.DB, error) {
	db, err := c.getDB()
	if err == nil {
		return db, nil
	}

	if connectErr := c.connectOnce(ctx); connectErr != nil {
		return nil, connectErr
	}

	return c.getDB()
}

func (c *Client) withRetry(ctx context.Context, operation string, fn func(context.Context, *sql.DB) error) error {
	started := time.Now()
	success := false
	defer func() {
		c.observeOperation(operation, time.Since(started), success)
	}()

	attempts := c.cfg.Retry.MaxRetries + 1
	backoff := c.cfg.Retry.InitialBackoff
	var lastErr error

	for attempt := 1; attempt <= attempts; attempt++ {
		db, err := c.ensureDB(ctx)
		if err != nil {
			lastErr = err
		} else {
			opErr := fn(ctx, db)
			if opErr == nil {
				success = true
				return nil
			}

			lastErr = opErr
			if !isTransient(opErr) {
				return opErr
			}
			c.markDisconnected(opErr)
		}

		if attempt == attempts {
			break
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}

		wait := c.withJitter(backoff)
		c.logger.Warn().
			Err(lastErr).
			Int("attempt", attempt).
			Str("operation", operation).
			Dur("retry_in", wait).
			Msg("transient sql failure")

		if !sleepContext(ctx, wait) {
			return ctx.Err()
		}

		backoff = nextBackoff(backoff, c.cfg.Retry.MaxBackoff)
	}

	if lastErr == nil {
		lastErr = ErrNotConnected
	}
	return lastErr
}

func (c *Client) markDisconnected(reason error) {
	if c.connected.Swap(false) {
		c.logger.Warn().Err(reason).Msg("sql connection marked disconnected")
		c.setConnectionStatus(false)
	}
	if err := c.closeDB(); err != nil {
		c.logger.Warn().Err(err).Msg("sql close after disconnect failed")
	}
}

func (c *Client) closeDB() error {
	c.mu.Lock()
	db := c.db
	c.db = nil
	c.connected.Store(false)
	c.mu.Unlock()
	c.setConnectionStatus(false)

	if db != nil {
		return db.Close()
	}
	return nil
}

func (c *Client) withJitter(duration time.Duration) time.Duration {
	if c.cfg.Retry.Jitter == 0 {
		return duration
	}
	jitterNs := c.rand.Int63n(c.cfg.Retry.Jitter.Nanoseconds() + 1)
	return duration + time.Duration(jitterNs)
}

func (c *Client) observeOperation(operation string, duration time.Duration, success bool) {
	if c.cfg.Observer == nil {
		return
	}
	c.cfg.Observer.ObserveSQLOperation(operation, duration, success)
}

func (c *Client) setConnectionStatus(connected bool) {
	if c.cfg.Observer == nil {
		return
	}
	c.cfg.Observer.SetSQLConnectionStatus(connected)
}

func nextBackoff(current, max time.Duration) time.Duration {
	next := current * 2
	if next > max {
		return max
	}
	return next
}

func isTransient(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, driver.ErrBadConn) {
		return true
	}
	if errors.Is(err, sql.ErrConnDone) {
		return true
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}

	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}

	message := strings.ToLower(err.Error())
	transientSubstrings := []string{
		"connection refused",
		"connection reset",
		"broken pipe",
		"server has gone away",
		"lost connection",
		"too many connections",
		"i/o timeout",
	}
	for _, candidate := range transientSubstrings {
		if strings.Contains(message, candidate) {
			return true
		}
	}

	return false
}

func sleepContext(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (c Config) String() string {
	return fmt.Sprintf("driver=%s, max_open=%d, max_idle=%d", c.Driver, c.MaxOpenConns, c.MaxIdleConns)
}

func normalizeConfig(cfg Config) Config {
	if strings.EqualFold(strings.TrimSpace(cfg.Driver), "mysql") && strings.TrimSpace(cfg.DSN) != "" {
		cfg.DSN = normalizeMySQLDSN(cfg.DSN)
	}
	return cfg
}

func normalizeMySQLDSN(dsn string) string {
	parsed, err := mysql.ParseDSN(dsn)
	if err != nil {
		return dsn
	}
	if !parsed.InterpolateParams {
		parsed.InterpolateParams = true
	}
	return parsed.FormatDSN()
}
