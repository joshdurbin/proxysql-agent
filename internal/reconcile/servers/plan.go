package servers

import (
	"context"
	"database/sql"
	"fmt"
	"sort"

	"github.com/joshdurbin/proxysql-agent/internal/proxysql/promotion"
	"github.com/joshdurbin/proxysql-agent/internal/proxysql/repository"
	proxysqlsqlc "github.com/joshdurbin/proxysql-agent/internal/proxysql/sqlc"
)

type CurrentState struct {
	Servers               []proxysqlsqlc.MysqlServer
	RuntimeServers        []proxysqlsqlc.RuntimeMysqlServer
	ReplicationHostgroups []proxysqlsqlc.MysqlReplicationHostgroup
	HostgroupAttributes   []proxysqlsqlc.MysqlHostgroupAttribute
}

type Summary struct {
	ServerUpserts               int
	ServerDeletes               int
	ReplicationHostgroupUpserts int
	ReplicationHostgroupDeletes int
	HostgroupAttributeUpserts   int
	HostgroupAttributeDeletes   int
}

func BuildPlan(current CurrentState, desired DesiredState) (promotion.Plan, Summary) {
	plan := promotion.NewPlan()
	summary := Summary{}

	addServerOperations(&plan, &summary, current.Servers, desired.Servers)
	addReplicationHostgroupOperations(&plan, &summary, current.ReplicationHostgroups, desired.ReplicationHostgroups)
	addHostgroupAttributeOperations(&plan, &summary, current.HostgroupAttributes, desired.HostgroupAttributes)

	return plan, summary
}

type serverKey struct {
	HostgroupID int32
	Hostname    string
	Port        int32
}

func (k serverKey) String() string {
	return fmt.Sprintf("%d/%s/%d", k.HostgroupID, k.Hostname, k.Port)
}

type replicationHostgroupKey struct {
	WriterHostgroup int32
	ReaderHostgroup int32
}

func (k replicationHostgroupKey) String() string {
	return fmt.Sprintf("%d/%d", k.WriterHostgroup, k.ReaderHostgroup)
}

func addServerOperations(plan *promotion.Plan, summary *Summary, current []proxysqlsqlc.MysqlServer, desired []proxysqlsqlc.UpsertMainMySQLServerParams) {
	currentByKey := make(map[serverKey]proxysqlsqlc.MysqlServer, len(current))
	desiredByKey := make(map[serverKey]proxysqlsqlc.UpsertMainMySQLServerParams, len(desired))

	for _, row := range current {
		currentByKey[serverKey{HostgroupID: row.HostgroupID, Hostname: row.Hostname, Port: row.Port}] = row
	}
	for _, row := range desired {
		desiredByKey[serverKey{HostgroupID: row.HostgroupID, Hostname: row.Hostname, Port: row.Port}] = row
	}

	desiredKeys := make([]serverKey, 0, len(desiredByKey))
	for key := range desiredByKey {
		desiredKeys = append(desiredKeys, key)
	}
	sort.Slice(desiredKeys, func(i, j int) bool { return desiredKeys[i].String() < desiredKeys[j].String() })

	for _, key := range desiredKeys {
		desiredRow := desiredByKey[key]
		currentRow, exists := currentByKey[key]
		if exists && serverRowsEqual(currentRow, desiredRow) {
			continue
		}
		row := desiredRow
		plan.Add(promotion.ModuleMySQLServers, "upsert-main-mysql-server-"+key.String(), func(ctx context.Context, q repository.Store) error {
			return q.UpsertMainMySQLServer(ctx, row)
		})
		summary.ServerUpserts++
	}

	currentKeys := make([]serverKey, 0, len(currentByKey))
	for key := range currentByKey {
		currentKeys = append(currentKeys, key)
	}
	sort.Slice(currentKeys, func(i, j int) bool { return currentKeys[i].String() < currentKeys[j].String() })

	for _, key := range currentKeys {
		if _, exists := desiredByKey[key]; exists {
			continue
		}
		deleteArg := proxysqlsqlc.DeleteMainMySQLServerParams{
			HostgroupID: key.HostgroupID,
			Hostname:    key.Hostname,
			Port:        key.Port,
		}
		plan.Add(promotion.ModuleMySQLServers, "delete-main-mysql-server-"+key.String(), func(ctx context.Context, q repository.Store) error {
			return q.DeleteMainMySQLServer(ctx, deleteArg)
		})
		summary.ServerDeletes++
	}
}

func addReplicationHostgroupOperations(plan *promotion.Plan, summary *Summary, current []proxysqlsqlc.MysqlReplicationHostgroup, desired []proxysqlsqlc.UpsertMainMySQLReplicationHostgroupParams) {
	currentByKey := make(map[replicationHostgroupKey]proxysqlsqlc.MysqlReplicationHostgroup, len(current))
	desiredByKey := make(map[replicationHostgroupKey]proxysqlsqlc.UpsertMainMySQLReplicationHostgroupParams, len(desired))

	for _, row := range current {
		currentByKey[replicationHostgroupKey{
			WriterHostgroup: row.WriterHostgroup,
			ReaderHostgroup: row.ReaderHostgroup,
		}] = row
	}
	for _, row := range desired {
		desiredByKey[replicationHostgroupKey{
			WriterHostgroup: row.WriterHostgroup,
			ReaderHostgroup: row.ReaderHostgroup,
		}] = row
	}

	desiredKeys := make([]replicationHostgroupKey, 0, len(desiredByKey))
	for key := range desiredByKey {
		desiredKeys = append(desiredKeys, key)
	}
	sort.Slice(desiredKeys, func(i, j int) bool { return desiredKeys[i].String() < desiredKeys[j].String() })

	for _, key := range desiredKeys {
		desiredRow := desiredByKey[key]
		currentRow, exists := currentByKey[key]
		if exists && replicationRowsEqual(currentRow, desiredRow) {
			continue
		}
		row := desiredRow
		plan.Add(promotion.ModuleMySQLReplicationHostgroups, "upsert-main-mysql-replication-hostgroup-"+key.String(), func(ctx context.Context, q repository.Store) error {
			return q.UpsertMainMySQLReplicationHostgroup(ctx, row)
		})
		summary.ReplicationHostgroupUpserts++
	}

	currentKeys := make([]replicationHostgroupKey, 0, len(currentByKey))
	for key := range currentByKey {
		currentKeys = append(currentKeys, key)
	}
	sort.Slice(currentKeys, func(i, j int) bool { return currentKeys[i].String() < currentKeys[j].String() })

	for _, key := range currentKeys {
		if _, exists := desiredByKey[key]; exists {
			continue
		}
		deleteArg := proxysqlsqlc.DeleteMainMySQLReplicationHostgroupParams{
			WriterHostgroup: key.WriterHostgroup,
			ReaderHostgroup: key.ReaderHostgroup,
		}
		plan.Add(promotion.ModuleMySQLReplicationHostgroups, "delete-main-mysql-replication-hostgroup-"+key.String(), func(ctx context.Context, q repository.Store) error {
			return q.DeleteMainMySQLReplicationHostgroup(ctx, deleteArg)
		})
		summary.ReplicationHostgroupDeletes++
	}
}

func addHostgroupAttributeOperations(plan *promotion.Plan, summary *Summary, current []proxysqlsqlc.MysqlHostgroupAttribute, desired []proxysqlsqlc.UpsertMainMySQLHostgroupAttributeParams) {
	currentByID := make(map[int32]proxysqlsqlc.MysqlHostgroupAttribute, len(current))
	desiredByID := make(map[int32]proxysqlsqlc.UpsertMainMySQLHostgroupAttributeParams, len(desired))

	for _, row := range current {
		currentByID[row.HostgroupID] = row
	}
	for _, row := range desired {
		desiredByID[row.HostgroupID] = row
	}

	desiredIDs := make([]int32, 0, len(desiredByID))
	for id := range desiredByID {
		desiredIDs = append(desiredIDs, id)
	}
	sort.Slice(desiredIDs, func(i, j int) bool { return desiredIDs[i] < desiredIDs[j] })

	for _, id := range desiredIDs {
		desiredRow := desiredByID[id]
		currentRow, exists := currentByID[id]
		if exists && hostgroupAttributeRowsEqual(currentRow, desiredRow) {
			continue
		}
		row := desiredRow
		plan.Add(promotion.ModuleMySQLHostgroupAttributes, fmt.Sprintf("upsert-main-mysql-hostgroup-attribute-%d", id), func(ctx context.Context, q repository.Store) error {
			return q.UpsertMainMySQLHostgroupAttribute(ctx, row)
		})
		summary.HostgroupAttributeUpserts++
	}

	currentIDs := make([]int32, 0, len(currentByID))
	for id := range currentByID {
		currentIDs = append(currentIDs, id)
	}
	sort.Slice(currentIDs, func(i, j int) bool { return currentIDs[i] < currentIDs[j] })

	for _, id := range currentIDs {
		if _, exists := desiredByID[id]; exists {
			continue
		}
		deleteID := id
		plan.Add(promotion.ModuleMySQLHostgroupAttributes, fmt.Sprintf("delete-main-mysql-hostgroup-attribute-%d", id), func(ctx context.Context, q repository.Store) error {
			return q.DeleteMainMySQLHostgroupAttribute(ctx, deleteID)
		})
		summary.HostgroupAttributeDeletes++
	}
}

func serverRowsEqual(current proxysqlsqlc.MysqlServer, desired proxysqlsqlc.UpsertMainMySQLServerParams) bool {
	return current.Status == desired.Status &&
		current.Weight == desired.Weight &&
		current.MaxConnections == desired.MaxConnections &&
		current.MaxReplicationLag == desired.MaxReplicationLag &&
		current.UseSsl == desired.UseSsl &&
		current.Comment == desired.Comment
}

func replicationRowsEqual(current proxysqlsqlc.MysqlReplicationHostgroup, desired proxysqlsqlc.UpsertMainMySQLReplicationHostgroupParams) bool {
	return current.MaxWriters == desired.MaxWriters &&
		current.CheckType == desired.CheckType &&
		current.Comment == desired.Comment
}

func hostgroupAttributeRowsEqual(current proxysqlsqlc.MysqlHostgroupAttribute, desired proxysqlsqlc.UpsertMainMySQLHostgroupAttributeParams) bool {
	return nullInt32Equal(current.MaxNumOnlineServers, desired.MaxNumOnlineServers) &&
		nullStringEqual(current.InitConnect, desired.InitConnect)
}

func nullInt32Equal(a, b sql.NullInt32) bool {
	if a.Valid != b.Valid {
		return false
	}
	if !a.Valid {
		return true
	}
	return a.Int32 == b.Int32
}

func nullStringEqual(a, b sql.NullString) bool {
	if a.Valid != b.Valid {
		return false
	}
	if !a.Valid {
		return true
	}
	return a.String == b.String
}

func sortServers(rows []proxysqlsqlc.UpsertMainMySQLServerParams) {
	sort.Slice(rows, func(i, j int) bool {
		a := rows[i]
		b := rows[j]
		if a.HostgroupID != b.HostgroupID {
			return a.HostgroupID < b.HostgroupID
		}
		if a.Hostname != b.Hostname {
			return a.Hostname < b.Hostname
		}
		return a.Port < b.Port
	})
}

func sortReplicationHostgroups(rows []proxysqlsqlc.UpsertMainMySQLReplicationHostgroupParams) {
	sort.Slice(rows, func(i, j int) bool {
		a := rows[i]
		b := rows[j]
		if a.WriterHostgroup != b.WriterHostgroup {
			return a.WriterHostgroup < b.WriterHostgroup
		}
		return a.ReaderHostgroup < b.ReaderHostgroup
	})
}

func sortHostgroupAttributes(rows []proxysqlsqlc.UpsertMainMySQLHostgroupAttributeParams) {
	sort.Slice(rows, func(i, j int) bool {
		return rows[i].HostgroupID < rows[j].HostgroupID
	})
}
