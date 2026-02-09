package queryrules

import (
	"database/sql"
	"fmt"
	"hash/crc32"
	"sort"
	"strings"

	consulwatch "github.com/joshdurbin/proxysql-agent/internal/consul"
	proxysqlsqlc "github.com/joshdurbin/proxysql-agent/internal/proxysql/sqlc"
	"gopkg.in/yaml.v3"
)

const (
	managedCommentPrefix = "[proxysql-agent]"
	ruleIDBase           = 10000
	ruleIDRange          = 900000
)

type PolicyRule struct {
	ID                   string `yaml:"id" json:"id"`
	Active               *bool  `yaml:"active" json:"active"`
	Username             string `yaml:"username" json:"username"`
	Schemaname           string `yaml:"schemaname" json:"schemaname"`
	ProxyAddr            string `yaml:"proxy_addr" json:"proxy_addr"`
	Digest               string `yaml:"digest" json:"digest"`
	MatchDigest          string `yaml:"match_digest" json:"match_digest"`
	DestinationHostgroup *int32 `yaml:"destination_hostgroup" json:"destination_hostgroup"`
	CacheTTL             *int32 `yaml:"cache_ttl" json:"cache_ttl"`
	Apply                *bool  `yaml:"apply" json:"apply"`
	Comment              string `yaml:"comment" json:"comment"`
}

type DesiredState struct {
	Rules []proxysqlsqlc.UpsertMainMySQLQueryRuleParams
}

func ParseKVPolicies(prefix, clusterName string, pairs []consulwatch.KVPair) (DesiredState, []string, error) {
	prefix = strings.TrimSpace(prefix)
	clusterName = strings.TrimSpace(clusterName)
	if prefix == "" {
		return DesiredState{}, nil, fmt.Errorf("query rules prefix cannot be empty")
	}
	if clusterName == "" {
		return DesiredState{}, nil, fmt.Errorf("cluster name cannot be empty")
	}

	desired := DesiredState{Rules: make([]proxysqlsqlc.UpsertMainMySQLQueryRuleParams, 0, len(pairs))}
	issues := make([]string, 0)
	assigned := make(map[int32]string, len(pairs))
	type candidatePair struct {
		key      string
		relative string
		value    string
	}
	candidates := make([]candidatePair, 0, len(pairs))
	hasClusterScoped := false

	for _, pair := range pairs {
		key := strings.TrimSpace(pair.Key)
		if key == "" {
			continue
		}
		relative, ok := relativePolicyKey(prefix, key)
		if !ok {
			continue
		}
		payload := strings.TrimSpace(string(pair.Value))
		if payload == "" {
			continue
		}
		if keyBelongsToClusterScope(relative, clusterName) {
			hasClusterScoped = true
		}
		candidates = append(candidates, candidatePair{
			key:      key,
			relative: relative,
			value:    payload,
		})
	}

	for _, candidate := range candidates {
		key := candidate.key
		relative := candidate.relative
		if hasClusterScoped {
			_, scoped, valid := resolvePolicyScope(relative, clusterName)
			if !valid || !scoped {
				continue
			}
		} else {
			if strings.Contains(relative, "/") {
				continue
			}
		}

		payload := candidate.value
		var policy PolicyRule
		if err := yaml.Unmarshal([]byte(payload), &policy); err != nil {
			issues = append(issues, fmt.Sprintf("parse query rule policy %q: %v", key, err))
			continue
		}
		if strings.TrimSpace(policy.Digest) == "" && strings.TrimSpace(policy.MatchDigest) == "" && strings.TrimSpace(policy.Username) == "" && strings.TrimSpace(policy.ProxyAddr) == "" {
			issues = append(issues, fmt.Sprintf("query rule policy %q must set at least one of digest, match_digest, username, or proxy_addr", key))
			continue
		}

		basis := key
		if strings.TrimSpace(policy.ID) != "" {
			basis = policy.ID
		}
		ruleID := allocateRuleID(basis, key, assigned)

		active := int8(1)
		if policy.Active != nil && !*policy.Active {
			active = 0
		}
		apply := int8(1)
		if policy.Apply != nil && !*policy.Apply {
			apply = 0
		}

		comment := strings.TrimSpace(policy.Comment)
		comment = managedComment(clusterName, key, comment)

		row := proxysqlsqlc.UpsertMainMySQLQueryRuleParams{
			RuleID:               ruleID,
			Active:               active,
			Username:             nullString(policy.Username),
			Schemaname:           nullString(policy.Schemaname),
			ProxyAddr:            nullString(policy.ProxyAddr),
			Digest:               nullString(policy.Digest),
			MatchDigest:          nullString(policy.MatchDigest),
			DestinationHostgroup: nullInt32(policy.DestinationHostgroup),
			CacheTtl:             nullInt32(policy.CacheTTL),
			Apply:                apply,
			Comment:              comment,
		}
		desired.Rules = append(desired.Rules, row)
	}

	sort.Slice(desired.Rules, func(i, j int) bool {
		return desired.Rules[i].RuleID < desired.Rules[j].RuleID
	})

	return desired, issues, nil
}

func relativePolicyKey(prefix, key string) (string, bool) {
	if !strings.HasPrefix(key, prefix) {
		return "", false
	}
	relative := strings.TrimPrefix(key, prefix)
	relative = strings.TrimPrefix(relative, "/")
	relative = strings.TrimSpace(relative)
	if relative == "" {
		return "", false
	}
	return relative, true
}

func keyBelongsToClusterScope(relative, clusterName string) bool {
	_, scoped, valid := resolvePolicyScope(relative, clusterName)
	return scoped && valid
}

func resolvePolicyScope(relative, clusterName string) (string, bool, bool) {
	parts := strings.SplitN(relative, "/", 2)
	if len(parts) == 1 {
		return strings.TrimSpace(parts[0]), false, strings.TrimSpace(parts[0]) != ""
	}

	scope := strings.TrimSpace(parts[0])
	if scope != clusterName {
		return "", true, false
	}
	name := strings.TrimSpace(parts[1])
	if name == "" {
		return "", true, false
	}
	return name, true, true
}

func managedComment(clusterName, key, userComment string) string {
	base := fmt.Sprintf("%s cluster=%s key=%s", managedCommentPrefix, clusterName, key)
	if userComment == "" {
		return base
	}
	return base + " " + userComment
}

func allocateRuleID(basis, key string, assigned map[int32]string) int32 {
	seed := strings.TrimSpace(basis)
	if seed == "" {
		seed = key
	}
	start := int32(ruleIDBase + (crc32.ChecksumIEEE([]byte(seed)) % ruleIDRange))
	candidate := start
	for {
		existing, exists := assigned[candidate]
		if !exists || existing == key {
			assigned[candidate] = key
			return candidate
		}
		candidate++
		if candidate >= int32(ruleIDBase+ruleIDRange) {
			candidate = int32(ruleIDBase)
		}
	}
}

func nullString(value string) sql.NullString {
	value = strings.TrimSpace(value)
	if value == "" {
		return sql.NullString{}
	}
	return sql.NullString{String: value, Valid: true}
}

func nullInt32(value *int32) sql.NullInt32 {
	if value == nil {
		return sql.NullInt32{}
	}
	return sql.NullInt32{Int32: *value, Valid: true}
}
