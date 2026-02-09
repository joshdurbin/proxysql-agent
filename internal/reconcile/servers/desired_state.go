package servers

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/joshdurbin/proxysql-agent/internal/config"
	consulwatch "github.com/joshdurbin/proxysql-agent/internal/consul"
	proxysqlsqlc "github.com/joshdurbin/proxysql-agent/internal/proxysql/sqlc"
)

type DesiredState struct {
	Servers               []proxysqlsqlc.UpsertMainMySQLServerParams
	ReplicationHostgroups []proxysqlsqlc.UpsertMainMySQLReplicationHostgroupParams
	HostgroupAttributes   []proxysqlsqlc.UpsertMainMySQLHostgroupAttributeParams
	RolePolicies          map[replicationHostgroupKey]RolePolicy
}

type RolePolicy struct {
	WriterWeight            int32
	ReaderWeight            int32
	WriterMaxReplicationLag int32
	ReaderMaxReplicationLag int32
}

func BuildDesiredState(clusterName string, nodes []consulwatch.ServiceNode, proliferation config.HostgroupProliferationConfig) (DesiredState, error) {
	return BuildDesiredStateWithPeerCount(clusterName, nodes, proliferation, 1)
}

func BuildDesiredStateWithPeerCount(clusterName string, nodes []consulwatch.ServiceNode, proliferation config.HostgroupProliferationConfig, activeProxyPeers int) (DesiredState, error) {
	clusterName = strings.TrimSpace(clusterName)
	if clusterName == "" {
		return DesiredState{}, errors.New("cluster name cannot be empty")
	}
	if len(proliferation.Pools) == 0 {
		return DesiredState{}, errors.New("hostgroup proliferation pools cannot be empty")
	}
	if activeProxyPeers <= 0 {
		activeProxyPeers = 1
	}

	activeNodes := filterActiveNodes(clusterName, nodes)

	checkType := inferCheckType(activeNodes)
	maxWriters := inferMaxWriters(activeNodes)
	desired := DesiredState{
		Servers:               make([]proxysqlsqlc.UpsertMainMySQLServerParams, 0, len(activeNodes)*len(proliferation.Pools)),
		ReplicationHostgroups: make([]proxysqlsqlc.UpsertMainMySQLReplicationHostgroupParams, 0, len(proliferation.Pools)),
		HostgroupAttributes:   make([]proxysqlsqlc.UpsertMainMySQLHostgroupAttributeParams, 0, len(proliferation.Pools)*2),
		RolePolicies:          make(map[replicationHostgroupKey]RolePolicy, len(proliferation.Pools)),
	}

	serverSeen := make(map[serverKey]struct{}, len(activeNodes)*len(proliferation.Pools))
	attrSeen := make(map[int32]struct{}, len(proliferation.Pools)*2)

	for _, pool := range proliferation.Pools {
		replication := proxysqlsqlc.UpsertMainMySQLReplicationHostgroupParams{
			WriterHostgroup: int32(pool.WriterHostgroup),
			ReaderHostgroup: int32(pool.ReaderHostgroup),
			MaxWriters:      int32(maxWriters),
			CheckType:       checkType,
			Comment:         fmt.Sprintf("%s-%s", clusterName, pool.Name),
		}
		desired.ReplicationHostgroups = append(desired.ReplicationHostgroups, replication)
		if pool.RoleRebalance {
			desired.RolePolicies[replicationHostgroupKey{
				WriterHostgroup: replication.WriterHostgroup,
				ReaderHostgroup: replication.ReaderHostgroup,
			}] = RolePolicy{
				WriterWeight:            int32(pool.WriterWeight),
				ReaderWeight:            int32(pool.ReaderWeight),
				WriterMaxReplicationLag: int32(pool.WriterMaxReplLag),
				ReaderMaxReplicationLag: int32(pool.ReaderMaxReplLag),
			}
		}

		writerAttr := proxysqlsqlc.UpsertMainMySQLHostgroupAttributeParams{
			HostgroupID:         int32(pool.WriterHostgroup),
			MaxNumOnlineServers: sql.NullInt32{Int32: 1, Valid: true},
			InitConnect:         nullString(pool.InitConnect),
		}
		if _, exists := attrSeen[writerAttr.HostgroupID]; !exists {
			attrSeen[writerAttr.HostgroupID] = struct{}{}
			desired.HostgroupAttributes = append(desired.HostgroupAttributes, writerAttr)
		}

		if strings.TrimSpace(pool.InitConnect) != "" {
			readerAttr := proxysqlsqlc.UpsertMainMySQLHostgroupAttributeParams{
				HostgroupID:         int32(pool.ReaderHostgroup),
				MaxNumOnlineServers: sql.NullInt32{},
				InitConnect:         nullString(pool.InitConnect),
			}
			if _, exists := attrSeen[readerAttr.HostgroupID]; !exists {
				attrSeen[readerAttr.HostgroupID] = struct{}{}
				desired.HostgroupAttributes = append(desired.HostgroupAttributes, readerAttr)
			}
		}

		for _, node := range activeNodes {
			status := strings.TrimSpace(node.Metadata.Status)
			if status == "" {
				status = "ONLINE"
			}
			if node.Metadata.MaintenanceMode {
				status = "OFFLINE_SOFT"
			}

			server := proxysqlsqlc.UpsertMainMySQLServerParams{
				HostgroupID:       int32(pool.ReaderHostgroup),
				Hostname:          node.Address,
				Port:              int32(node.Port),
				Status:            status,
				Weight:            int32(node.Metadata.Weight),
				MaxConnections:    distributeNodeConnections(node.Metadata.MaxConnections, activeProxyPeers),
				MaxReplicationLag: int32(node.Metadata.MaxReplicationLag),
				UseSsl:            boolToTinyInt(node.Metadata.UseSSL),
				Comment:           fmt.Sprintf("%s-%s", displayNodeName(node), pool.Name),
			}

			key := serverKey{
				HostgroupID: server.HostgroupID,
				Hostname:    server.Hostname,
				Port:        server.Port,
			}
			if _, exists := serverSeen[key]; exists {
				continue
			}
			serverSeen[key] = struct{}{}
			desired.Servers = append(desired.Servers, server)
		}
	}

	sortServers(desired.Servers)
	sortReplicationHostgroups(desired.ReplicationHostgroups)
	sortHostgroupAttributes(desired.HostgroupAttributes)

	return desired, nil
}

func filterActiveNodes(clusterName string, nodes []consulwatch.ServiceNode) []consulwatch.ServiceNode {
	out := make([]consulwatch.ServiceNode, 0, len(nodes))
	for _, node := range nodes {
		if strings.TrimSpace(node.Address) == "" || node.Port <= 0 {
			continue
		}
		if strings.TrimSpace(node.Metadata.Cluster) != "" && strings.TrimSpace(node.Metadata.Cluster) != clusterName {
			continue
		}
		out = append(out, node)
	}
	return out
}

func inferCheckType(nodes []consulwatch.ServiceNode) string {
	for _, node := range nodes {
		checkType := strings.TrimSpace(node.Metadata.CheckType)
		if checkType != "" {
			return checkType
		}
	}
	return "read_only"
}

func inferMaxWriters(nodes []consulwatch.ServiceNode) int {
	maxWriters := 1
	for _, node := range nodes {
		if node.Metadata.MaxWritersInGroup > maxWriters {
			maxWriters = node.Metadata.MaxWritersInGroup
		}
	}
	if maxWriters <= 0 {
		return 1
	}
	return maxWriters
}

func displayNodeName(node consulwatch.ServiceNode) string {
	if strings.TrimSpace(node.NodeName) != "" {
		return node.NodeName
	}
	return node.Address
}

func nullString(raw string) sql.NullString {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return sql.NullString{}
	}
	return sql.NullString{String: raw, Valid: true}
}

func boolToTinyInt(value bool) int8 {
	if value {
		return 1
	}
	return 0
}

func distributeNodeConnections(maxConnections int, activeProxyPeers int) int32 {
	if maxConnections <= 0 {
		return 1
	}
	if activeProxyPeers <= 1 {
		return int32(maxConnections)
	}
	perPeer := maxConnections / activeProxyPeers
	if perPeer <= 0 {
		perPeer = 1
	}
	return int32(perPeer)
}
