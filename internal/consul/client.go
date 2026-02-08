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

type serviceRegistryAPI interface {
	ServiceRegister(service *consulapi.AgentServiceRegistration) error
	ServiceDeregister(serviceID string) error
	Checks() (map[string]*consulapi.AgentCheck, error)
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
	cfg      Config
	backend  serviceKVAPI
	registry serviceRegistryAPI
	logger   zerolog.Logger
}

type AgentServiceRegistration struct {
	ServiceID       string
	ServiceName     string
	Address         string
	Port            int
	ClusterName     string
	UpstreamService string
	PrometheusPath  string
	HealthPath      string
	CheckInterval   time.Duration
	CheckTimeout    time.Duration
	DeregisterAfter time.Duration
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
		cfg:      normalized,
		backend:  &clientAdapter{client: apiClient},
		registry: apiClient.Agent(),
		logger:   logger,
	}, nil
}

func (c *Client) NewWatcher() *Watcher {
	return NewWatcher(c.backend, c.cfg.WaitTime, c.cfg.ErrorBackoff, c.logger)
}

func (c *Client) RegisterAgentService(reg AgentServiceRegistration) error {
	if c.registry == nil {
		return errors.New("consul service registry is not configured")
	}
	if strings.TrimSpace(reg.ServiceName) == "" {
		return errors.New("agent service name cannot be empty")
	}
	if strings.TrimSpace(reg.ServiceID) == "" {
		return errors.New("agent service id cannot be empty")
	}
	if strings.TrimSpace(reg.Address) == "" {
		return errors.New("agent service address cannot be empty")
	}
	if reg.Port <= 0 {
		return errors.New("agent service port must be greater than zero")
	}
	if strings.TrimSpace(reg.ClusterName) == "" {
		return errors.New("agent service cluster cannot be empty")
	}
	if strings.TrimSpace(reg.UpstreamService) == "" {
		return errors.New("agent service upstream_service cannot be empty")
	}
	if strings.TrimSpace(reg.PrometheusPath) == "" {
		return errors.New("agent service prometheus path cannot be empty")
	}
	if strings.TrimSpace(reg.HealthPath) == "" {
		return errors.New("agent service health path cannot be empty")
	}
	if reg.CheckInterval <= 0 {
		return errors.New("agent service check interval must be greater than zero")
	}
	if reg.CheckTimeout <= 0 {
		return errors.New("agent service check timeout must be greater than zero")
	}
	if reg.DeregisterAfter <= 0 {
		return errors.New("agent service deregister timeout must be greater than zero")
	}

	trimmedPromPath := strings.TrimSpace(reg.PrometheusPath)
	trimmedHealthPath := strings.TrimSpace(reg.HealthPath)
	tags := []string{
		"prometheus:true",
		fmt.Sprintf("prometheus-port:%d", reg.Port),
		fmt.Sprintf("prometheus-path:%s", trimmedPromPath),
	}
	meta := map[string]string{
		"cluster":          strings.TrimSpace(reg.ClusterName),
		"upstream_service": strings.TrimSpace(reg.UpstreamService),
	}
	checkURL := fmt.Sprintf("http://%s:%d%s", strings.TrimSpace(reg.Address), reg.Port, trimmedHealthPath)

	payload := &consulapi.AgentServiceRegistration{
		ID:      strings.TrimSpace(reg.ServiceID),
		Name:    strings.TrimSpace(reg.ServiceName),
		Address: strings.TrimSpace(reg.Address),
		Port:    reg.Port,
		Tags:    tags,
		Meta:    meta,
		Check: &consulapi.AgentServiceCheck{
			HTTP:                           checkURL,
			Interval:                       reg.CheckInterval.String(),
			Timeout:                        reg.CheckTimeout.String(),
			DeregisterCriticalServiceAfter: reg.DeregisterAfter.String(),
		},
	}

	if err := c.registry.ServiceRegister(payload); err != nil {
		return fmt.Errorf("register consul agent service %q: %w", payload.ID, err)
	}

	c.logger.Info().
		Str("service_name", payload.Name).
		Str("service_id", payload.ID).
		Str("address", payload.Address).
		Int("port", payload.Port).
		Strs("tags", payload.Tags).
		Msg("registered proxysql-agent consul service")
	return nil
}

func (c *Client) DeregisterService(serviceID string) error {
	if c.registry == nil {
		return errors.New("consul service registry is not configured")
	}
	serviceID = strings.TrimSpace(serviceID)
	if serviceID == "" {
		return errors.New("service id cannot be empty")
	}
	if err := c.registry.ServiceDeregister(serviceID); err != nil {
		return fmt.Errorf("deregister consul service %q: %w", serviceID, err)
	}
	c.logger.Info().Str("service_id", serviceID).Msg("deregistered proxysql-agent consul service")
	return nil
}

func (c *Client) IsLocalNodeInMaintenance() (bool, error) {
	if c.registry == nil {
		return false, errors.New("consul service registry is not configured")
	}

	checks, err := c.registry.Checks()
	if err != nil {
		return false, fmt.Errorf("fetch local consul checks: %w", err)
	}

	for checkID, check := range checks {
		id := strings.ToLower(strings.TrimSpace(checkID))
		name := ""
		status := ""
		if check != nil {
			name = strings.ToLower(strings.TrimSpace(check.Name))
			status = strings.ToLower(strings.TrimSpace(check.Status))
			if id == "" {
				id = strings.ToLower(strings.TrimSpace(check.CheckID))
			}
		}

		if strings.Contains(id, "_node_maintenance") || strings.Contains(name, "node maintenance") {
			if status == "" || status != strings.ToLower(consulapi.HealthPassing) {
				return true, nil
			}
		}
	}

	return false, nil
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
	if normalized.Token == "" {
		return Config{}, errors.New("consul ACL token cannot be empty")
	}
	if normalized.WaitTime <= 0 {
		return Config{}, errors.New("consul wait time must be greater than zero")
	}
	if normalized.ErrorBackoff <= 0 {
		return Config{}, errors.New("consul error backoff must be greater than zero")
	}
	return normalized, nil
}
