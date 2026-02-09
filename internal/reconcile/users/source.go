package users

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/joshdurbin/proxysql-agent/internal/config"
	"github.com/joshdurbin/proxysql-agent/internal/mysqlsource"
	"github.com/rs/zerolog"
)

type SourceUser struct {
	Username string
	Password string
}

type Source interface {
	FetchUsers(ctx context.Context, nodes []mysqlsource.Node, writerPriority bool) ([]SourceUser, mysqlsource.Node, error)
}

type MySQLSource struct {
	dsnTemplate      string
	operationTimeout time.Duration
	logger           zerolog.Logger
	writerProbe      func(context.Context, mysqlsource.Node) (bool, error)
}

func NewMySQLSource(dsnTemplate string, operationTimeout time.Duration, logger zerolog.Logger) (*MySQLSource, error) {
	template := strings.TrimSpace(dsnTemplate)
	if template == "" {
		return nil, fmt.Errorf("mysql source dsn template cannot be empty")
	}
	if !strings.Contains(template, "%s") || !strings.Contains(template, "%d") {
		return nil, fmt.Errorf("mysql source dsn template must include %%s host and %%d port placeholders")
	}
	if operationTimeout <= 0 {
		return nil, fmt.Errorf("mysql source operation timeout must be greater than zero")
	}
	return &MySQLSource{
		dsnTemplate:      template,
		operationTimeout: operationTimeout,
		logger:           logger,
		writerProbe:      nil,
	}, nil
}

func (s *MySQLSource) FetchUsers(ctx context.Context, nodes []mysqlsource.Node, writerPriority bool) ([]SourceUser, mysqlsource.Node, error) {
	if len(nodes) == 0 {
		return nil, mysqlsource.Node{}, fmt.Errorf("no mysql nodes available for user source")
	}

	ordered := orderedNodes(nodes)
	if writerPriority {
		ordered = s.prioritizeWriterNodes(ctx, ordered)
	}

	var lastErr error
	for _, node := range ordered {
		users, err := s.fetchUsersFromNode(ctx, node)
		if err != nil {
			lastErr = err
			s.logger.Warn().Err(err).Str("node", node.Key()).Msg("failed to load users from mysql source node")
			continue
		}
		return users, node, nil
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("failed to load users from mysql source nodes")
	}
	return nil, mysqlsource.Node{}, lastErr
}

func (s *MySQLSource) fetchUsersFromNode(ctx context.Context, node mysqlsource.Node) ([]SourceUser, error) {
	dsn := fmt.Sprintf(s.dsnTemplate, node.Address, node.Port)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	defer db.Close()

	queryCtx, cancel := context.WithTimeout(ctx, s.operationTimeout)
	defer cancel()

	rows, err := db.QueryContext(queryCtx, `
		SELECT user, host, authentication_string, account_locked
		FROM mysql.user
		WHERE user <> ''
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	type candidate struct {
		password string
		host     string
	}
	byUsername := make(map[string]candidate)

	for rows.Next() {
		var username string
		var host string
		var authString sql.NullString
		var accountLocked sql.NullString
		if err := rows.Scan(&username, &host, &authString, &accountLocked); err != nil {
			return nil, err
		}

		username = strings.TrimSpace(username)
		if username == "" || isSystemUser(username) {
			continue
		}
		if strings.EqualFold(accountLocked.String, "Y") {
			continue
		}

		password := authString.String
		if !authString.Valid || strings.TrimSpace(password) == "" {
			continue
		}

		existing, exists := byUsername[username]
		if !exists || hostPriority(host) < hostPriority(existing.host) {
			byUsername[username] = candidate{
				password: password,
				host:     host,
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	users := make([]SourceUser, 0, len(byUsername))
	for username, candidate := range byUsername {
		users = append(users, SourceUser{
			Username: username,
			Password: candidate.password,
		})
	}
	sort.Slice(users, func(i, j int) bool {
		return users[i].Username < users[j].Username
	})
	return users, nil
}

func (s *MySQLSource) prioritizeWriterNodes(ctx context.Context, nodes []mysqlsource.Node) []mysqlsource.Node {
	writers := make([]mysqlsource.Node, 0, len(nodes))
	unknown := make([]mysqlsource.Node, 0, len(nodes))
	readers := make([]mysqlsource.Node, 0, len(nodes))

	for _, node := range nodes {
		writable, err := s.nodeIsWritable(ctx, node)
		if err != nil {
			s.logger.Warn().Err(err).Str("node", node.Key()).Msg("failed to probe mysql node read_only status for writer priority")
			unknown = append(unknown, node)
			continue
		}
		if writable {
			writers = append(writers, node)
			continue
		}
		readers = append(readers, node)
	}

	ordered := make([]mysqlsource.Node, 0, len(nodes))
	ordered = append(ordered, writers...)
	ordered = append(ordered, unknown...)
	ordered = append(ordered, readers...)
	return ordered
}

func (s *MySQLSource) nodeIsWritable(ctx context.Context, node mysqlsource.Node) (bool, error) {
	if s.writerProbe != nil {
		return s.writerProbe(ctx, node)
	}

	dsn := fmt.Sprintf(s.dsnTemplate, node.Address, node.Port)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return false, err
	}
	defer db.Close()

	probeCtx, cancel := context.WithTimeout(ctx, s.operationTimeout)
	defer cancel()

	var readOnly int
	if err := db.QueryRowContext(probeCtx, "SELECT @@GLOBAL.read_only").Scan(&readOnly); err != nil {
		return false, err
	}
	return readOnly == 0, nil
}

func hostPriority(host string) int {
	host = strings.TrimSpace(strings.ToLower(host))
	switch host {
	case "":
		return 1000
	case "%":
		return 300
	case "localhost":
		return 50
	case "127.0.0.1", "::1":
		return 40
	}
	if strings.ContainsAny(host, "%_") {
		return 200
	}
	return 0
}

func orderedNodes(nodes []mysqlsource.Node) []mysqlsource.Node {
	out := append([]mysqlsource.Node(nil), nodes...)
	sort.Slice(out, func(i, j int) bool {
		return out[i].Key() < out[j].Key()
	})
	return out
}

func isSystemUser(username string) bool {
	switch strings.ToLower(strings.TrimSpace(username)) {
	case "mysql.session", "mysql.sys", "mysql.infoschema", "mysqlxsys":
		return true
	default:
		return false
	}
}

type Policy struct {
	DefaultHostgroup int32
	DefaultMaxConn   int32
	WriterPriority   bool
	ClusterName      string

	poolUserHostgroup    map[string]int32
	poolPatternHostgroup []compiledPatternHostgroup
	poolUserMaxConn      map[string]int32
	poolPatternMaxConn   []compiledPatternMaxConn

	frontendPatterns []compiledFrontendRule
}

type compiledFrontendRule struct {
	pattern        *regexp.Regexp
	defaultHostgrp int32
	maxConn        int32
}

type compiledPatternHostgroup struct {
	pattern    *regexp.Regexp
	hostgroup  int32
	maxConn    int32
	precedence int
}

type compiledPatternMaxConn struct {
	pattern *regexp.Regexp
	maxConn int32
}

func BuildPolicy(cfg config.Config) (Policy, error) {
	policy := Policy{
		DefaultHostgroup:     int32(cfg.LBHostgroupMapping.ReadWrite),
		DefaultMaxConn:       int32(cfg.FrontendLimits.DefaultMaxConnections),
		WriterPriority:       cfg.UserSync.WriterPriority,
		ClusterName:          cfg.ClusterName,
		poolUserHostgroup:    make(map[string]int32),
		poolUserMaxConn:      make(map[string]int32),
		frontendPatterns:     make([]compiledFrontendRule, 0, len(cfg.FrontendLimits.RegexRules)),
		poolPatternHostgroup: make([]compiledPatternHostgroup, 0),
		poolPatternMaxConn:   make([]compiledPatternMaxConn, 0),
	}

	for _, pool := range cfg.HostgroupProliferation.Pools {
		hostgroup := int32(pool.WriterHostgroup)
		maxConn := int32(pool.MaxConnections)

		for _, username := range pool.Usernames {
			username = strings.TrimSpace(username)
			if username == "" {
				continue
			}
			policy.poolUserHostgroup[username] = hostgroup
			policy.poolUserMaxConn[username] = maxConn
		}

		for _, patternRaw := range pool.UsernamePatterns {
			pattern, err := regexp.Compile(patternRaw)
			if err != nil {
				return Policy{}, fmt.Errorf("compile pool username pattern %q: %w", patternRaw, err)
			}
			policy.poolPatternHostgroup = append(policy.poolPatternHostgroup, compiledPatternHostgroup{
				pattern:   pattern,
				hostgroup: hostgroup,
				maxConn:   maxConn,
			})
			policy.poolPatternMaxConn = append(policy.poolPatternMaxConn, compiledPatternMaxConn{
				pattern: pattern,
				maxConn: maxConn,
			})
		}
	}

	for _, rule := range cfg.FrontendLimits.RegexRules {
		pattern, err := regexp.Compile(rule.Pattern)
		if err != nil {
			return Policy{}, fmt.Errorf("compile frontend regex %q: %w", rule.Pattern, err)
		}
		policy.frontendPatterns = append(policy.frontendPatterns, compiledFrontendRule{
			pattern:        pattern,
			defaultHostgrp: int32(rule.DefaultHostgroup),
			maxConn:        int32(rule.MaxConnections),
		})
	}

	return policy, nil
}

func (p Policy) Resolve(username string) (defaultHostgroup int32, maxConn int32) {
	username = strings.TrimSpace(username)
	if hostgroup, ok := p.poolUserHostgroup[username]; ok {
		max := p.DefaultMaxConn
		if poolMax, exists := p.poolUserMaxConn[username]; exists {
			max = poolMax
		}
		return hostgroup, max
	}

	for _, entry := range p.poolPatternHostgroup {
		if entry.pattern.MatchString(username) {
			return entry.hostgroup, entry.maxConn
		}
	}

	for _, rule := range p.frontendPatterns {
		if rule.pattern.MatchString(username) {
			return rule.defaultHostgrp, rule.maxConn
		}
	}

	return p.DefaultHostgroup, p.DefaultMaxConn
}
