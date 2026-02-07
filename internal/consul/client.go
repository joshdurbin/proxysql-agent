package consul

import (
	"errors"
	"fmt"
	"strings"
	"time"

	consulapi "github.com/hashicorp/consul/api"
	"github.com/rs/zerolog"
)

const (
	defaultWaitTime     = 30 * time.Second
	defaultErrorBackoff = 2 * time.Second
)

type Config struct {
	Address      string
	Token        string
	Datacenter   string
	WaitTime     time.Duration
	ErrorBackoff time.Duration
}

type serviceKVAPI interface {
	HealthService(service string, query *consulapi.QueryOptions) ([]*consulapi.ServiceEntry, *consulapi.QueryMeta, error)
	KVList(prefix string, query *consulapi.QueryOptions) (consulapi.KVPairs, *consulapi.QueryMeta, error)
}

type clientAdapter struct {
	client *consulapi.Client
}

func (c *clientAdapter) HealthService(service string, query *consulapi.QueryOptions) ([]*consulapi.ServiceEntry, *consulapi.QueryMeta, error) {
	return c.client.Health().Service(service, "", false, query)
}

func (c *clientAdapter) KVList(prefix string, query *consulapi.QueryOptions) (consulapi.KVPairs, *consulapi.QueryMeta, error) {
	return c.client.KV().List(prefix, query)
}

type Client struct {
	cfg     Config
	backend serviceKVAPI
	logger  zerolog.Logger
}

func NewClient(cfg Config, logger zerolog.Logger) (*Client, error) {
	normalized, err := normalizeConfig(cfg)
	if err != nil {
		return nil, err
	}

	apiCfg := consulapi.DefaultConfig()
	apiCfg.Address = normalized.Address
	if normalized.Token != "" {
		apiCfg.Token = normalized.Token
	}
	if normalized.Datacenter != "" {
		apiCfg.Datacenter = normalized.Datacenter
	}

	apiClient, err := consulapi.NewClient(apiCfg)
	if err != nil {
		return nil, fmt.Errorf("create consul client: %w", err)
	}

	return &Client{
		cfg:     normalized,
		backend: &clientAdapter{client: apiClient},
		logger:  logger,
	}, nil
}

func (c *Client) NewWatcher() *Watcher {
	return NewWatcher(c.backend, c.cfg.WaitTime, c.cfg.ErrorBackoff, c.logger)
}

func normalizeConfig(cfg Config) (Config, error) {
	normalized := cfg
	normalized.Address = strings.TrimSpace(normalized.Address)
	normalized.Token = strings.TrimSpace(normalized.Token)
	normalized.Datacenter = strings.TrimSpace(normalized.Datacenter)
	if normalized.WaitTime <= 0 {
		normalized.WaitTime = defaultWaitTime
	}
	if normalized.ErrorBackoff <= 0 {
		normalized.ErrorBackoff = defaultErrorBackoff
	}

	if normalized.Address == "" {
		return Config{}, errors.New("consul address cannot be empty")
	}
	if normalized.WaitTime <= 0 {
		return Config{}, errors.New("consul wait time must be greater than zero")
	}
	if normalized.ErrorBackoff <= 0 {
		return Config{}, errors.New("consul error backoff must be greater than zero")
	}
	return normalized, nil
}
