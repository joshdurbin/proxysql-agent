package servers

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/joshdurbin/proxysql-agent/internal/proxysql/promotion"
	"github.com/joshdurbin/proxysql-agent/internal/proxysql/repository"
	proxysqlsqlc "github.com/joshdurbin/proxysql-agent/internal/proxysql/sqlc"
	"github.com/rs/zerolog"
)

type TxRunner interface {
	InTx(ctx context.Context, operation string, fn func(context.Context, repository.Store) error) error
}

type PromotionApplier interface {
	Apply(ctx context.Context, plan promotion.Plan) error
}

type Reconciler struct {
	runner   TxRunner
	promoter PromotionApplier
	cfg      Config
	now      func() time.Time
	logger   zerolog.Logger

	mu           sync.Mutex
	missingSince map[serverKey]time.Time
}

type Config struct {
	DisappearanceTTL time.Duration
}

func NewReconciler(runner TxRunner, promoter PromotionApplier, cfg Config, logger zerolog.Logger) (*Reconciler, error) {
	if runner == nil {
		return nil, errors.New("tx runner cannot be nil")
	}
	if promoter == nil {
		return nil, errors.New("promotion applier cannot be nil")
	}
	if cfg.DisappearanceTTL < 0 {
		return nil, errors.New("disappearance ttl cannot be negative")
	}

	return &Reconciler{
		runner:       runner,
		promoter:     promoter,
		cfg:          cfg,
		now:          time.Now,
		logger:       logger,
		missingSince: make(map[serverKey]time.Time),
	}, nil
}

func (r *Reconciler) Reconcile(ctx context.Context, desired DesiredState) (Summary, error) {
	current, err := r.readCurrentState(ctx)
	if err != nil {
		return Summary{}, err
	}

	desired = r.applyDisappearancePolicy(current, desired)
	desired = r.applyRuntimeRolePolicies(current, desired)

	plan, summary := BuildPlan(current, desired)
	if len(plan.Operations) == 0 {
		r.logger.Info().Msg("server reconcile found no changes")
		return summary, nil
	}

	if err := r.promoter.Apply(ctx, plan); err != nil {
		return Summary{}, fmt.Errorf("apply server reconcile plan: %w", err)
	}

	r.logger.Info().
		Int("server_upserts", summary.ServerUpserts).
		Int("server_deletes", summary.ServerDeletes).
		Int("replication_upserts", summary.ReplicationHostgroupUpserts).
		Int("replication_deletes", summary.ReplicationHostgroupDeletes).
		Int("hostgroup_attribute_upserts", summary.HostgroupAttributeUpserts).
		Int("hostgroup_attribute_deletes", summary.HostgroupAttributeDeletes).
		Msg("server reconcile applied")

	return summary, nil
}

func (r *Reconciler) readCurrentState(ctx context.Context) (CurrentState, error) {
	var current CurrentState
	err := r.runner.InTx(ctx, "read-current-server-config", func(txCtx context.Context, q repository.Store) error {
		var err error

		current.Servers, err = q.ListMainMySQLServers(txCtx)
		if err != nil {
			return fmt.Errorf("list mysql_servers: %w", err)
		}
		current.RuntimeServers, err = q.ListRuntimeMySQLServers(txCtx)
		if err != nil {
			return fmt.Errorf("list runtime_mysql_servers: %w", err)
		}

		current.ReplicationHostgroups, err = q.ListMainMySQLReplicationHostgroups(txCtx)
		if err != nil {
			return fmt.Errorf("list mysql_replication_hostgroups: %w", err)
		}

		current.HostgroupAttributes, err = q.ListMainMySQLHostgroupAttributes(txCtx)
		if err != nil {
			return fmt.Errorf("list mysql_hostgroup_attributes: %w", err)
		}

		return nil
	})
	if err != nil {
		return CurrentState{}, err
	}

	return current, nil
}

func (r *Reconciler) applyDisappearancePolicy(current CurrentState, desired DesiredState) DesiredState {
	ttl := r.cfg.DisappearanceTTL
	if ttl <= 0 {
		r.pruneMissingState(current, desired)
		return desired
	}

	now := r.now().UTC()

	currentByKey := make(map[serverKey]proxysqlsqlc.MysqlServer, len(current.Servers))
	for _, row := range current.Servers {
		key := serverKey{
			HostgroupID: row.HostgroupID,
			Hostname:    row.Hostname,
			Port:        row.Port,
		}
		currentByKey[key] = row
	}

	desiredByKey := make(map[serverKey]struct{}, len(desired.Servers))
	for _, row := range desired.Servers {
		key := serverKey{
			HostgroupID: row.HostgroupID,
			Hostname:    row.Hostname,
			Port:        row.Port,
		}
		desiredByKey[key] = struct{}{}
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	augmented := append([]proxysqlsqlc.UpsertMainMySQLServerParams(nil), desired.Servers...)
	for key, row := range currentByKey {
		if _, exists := desiredByKey[key]; exists {
			delete(r.missingSince, key)
			continue
		}

		firstMissingAt, exists := r.missingSince[key]
		if !exists {
			firstMissingAt = now
			r.missingSince[key] = firstMissingAt
			r.logger.Warn().
				Str("server", key.String()).
				Dur("delete_after", ttl).
				Msg("server disappeared from consul; entering grace period before deletion")
		}

		age := now.Sub(firstMissingAt)
		if age < ttl {
			augmented = append(augmented, proxysqlsqlc.UpsertMainMySQLServerParams{
				HostgroupID:       row.HostgroupID,
				Hostname:          row.Hostname,
				Port:              row.Port,
				Status:            "OFFLINE_SOFT",
				Weight:            row.Weight,
				MaxConnections:    row.MaxConnections,
				MaxReplicationLag: row.MaxReplicationLag,
				UseSsl:            row.UseSsl,
				Comment:           row.Comment,
			})
			continue
		}

		r.logger.Info().
			Str("server", key.String()).
			Dur("age", age).
			Msg("server disappearance grace period elapsed; delete allowed")
		delete(r.missingSince, key)
	}

	for key := range r.missingSince {
		if _, inCurrent := currentByKey[key]; inCurrent {
			continue
		}
		if _, inDesired := desiredByKey[key]; inDesired {
			continue
		}
		delete(r.missingSince, key)
	}

	sortServers(augmented)
	desired.Servers = augmented
	return desired
}

func (r *Reconciler) pruneMissingState(current CurrentState, desired DesiredState) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if len(r.missingSince) == 0 {
		return
	}

	currentKeys := make(map[serverKey]struct{}, len(current.Servers))
	for _, row := range current.Servers {
		currentKeys[serverKey{
			HostgroupID: row.HostgroupID,
			Hostname:    row.Hostname,
			Port:        row.Port,
		}] = struct{}{}
	}

	desiredKeys := make(map[serverKey]struct{}, len(desired.Servers))
	for _, row := range desired.Servers {
		desiredKeys[serverKey{
			HostgroupID: row.HostgroupID,
			Hostname:    row.Hostname,
			Port:        row.Port,
		}] = struct{}{}
	}

	for key := range r.missingSince {
		if _, inCurrent := currentKeys[key]; !inCurrent {
			delete(r.missingSince, key)
			continue
		}
		if _, inDesired := desiredKeys[key]; inDesired {
			delete(r.missingSince, key)
		}
	}
}

func (r *Reconciler) applyRuntimeRolePolicies(current CurrentState, desired DesiredState) DesiredState {
	if len(desired.RolePolicies) == 0 || len(current.RuntimeServers) == 0 {
		return desired
	}

	desiredIndex := make(map[serverKey]int, len(desired.Servers))
	for i, row := range desired.Servers {
		desiredIndex[serverKey{
			HostgroupID: row.HostgroupID,
			Hostname:    row.Hostname,
			Port:        row.Port,
		}] = i
	}

	currentMainByKey := make(map[serverKey]proxysqlsqlc.MysqlServer, len(current.Servers))
	for _, row := range current.Servers {
		currentMainByKey[serverKey{
			HostgroupID: row.HostgroupID,
			Hostname:    row.Hostname,
			Port:        row.Port,
		}] = row
	}

	runtimeOnlineByHostgroup := make(map[int32][]proxysqlsqlc.RuntimeMysqlServer)
	for _, row := range current.RuntimeServers {
		if !strings.EqualFold(strings.TrimSpace(row.Status), "ONLINE") {
			continue
		}
		runtimeOnlineByHostgroup[row.HostgroupID] = append(runtimeOnlineByHostgroup[row.HostgroupID], row)
	}
	for hostgroupID := range runtimeOnlineByHostgroup {
		rows := runtimeOnlineByHostgroup[hostgroupID]
		sort.Slice(rows, func(i, j int) bool {
			if rows[i].Hostname != rows[j].Hostname {
				return rows[i].Hostname < rows[j].Hostname
			}
			return rows[i].Port < rows[j].Port
		})
		runtimeOnlineByHostgroup[hostgroupID] = rows
	}

	for _, replication := range desired.ReplicationHostgroups {
		pair := replicationHostgroupKey{
			WriterHostgroup: replication.WriterHostgroup,
			ReaderHostgroup: replication.ReaderHostgroup,
		}
		policy, exists := desired.RolePolicies[pair]
		if !exists {
			continue
		}

		writerRows := runtimeOnlineByHostgroup[pair.WriterHostgroup]
		if len(writerRows) == 0 {
			readerSnapshot := append([]proxysqlsqlc.UpsertMainMySQLServerParams(nil), desired.Servers...)
			for _, readerDesired := range readerSnapshot {
				if readerDesired.HostgroupID != pair.ReaderHostgroup {
					continue
				}
				writerKey := serverKey{
					HostgroupID: pair.WriterHostgroup,
					Hostname:    readerDesired.Hostname,
					Port:        readerDesired.Port,
				}
				writerIdx, foundWriter := desiredIndex[writerKey]
				if !foundWriter {
					writerClone := readerDesired
					writerClone.HostgroupID = pair.WriterHostgroup
					desired.Servers = append(desired.Servers, writerClone)
					writerIdx = len(desired.Servers) - 1
					desiredIndex[writerKey] = writerIdx
				}
				desired.Servers[writerIdx].Weight = policy.WriterWeight
				desired.Servers[writerIdx].MaxReplicationLag = policy.WriterMaxReplicationLag
			}
			continue
		}
		activeWriter := writerRows[0]

		writerKey := serverKey{
			HostgroupID: pair.WriterHostgroup,
			Hostname:    activeWriter.Hostname,
			Port:        activeWriter.Port,
		}
		writerIdx, foundWriter := desiredIndex[writerKey]
		if !foundWriter {
			desired.Servers = append(desired.Servers, buildDesiredRowFromRuntimeOrMain(writerKey, activeWriter, currentMainByKey))
			writerIdx = len(desired.Servers) - 1
			desiredIndex[writerKey] = writerIdx
		}
		desired.Servers[writerIdx].Status = "ONLINE"
		desired.Servers[writerIdx].Weight = policy.WriterWeight
		desired.Servers[writerIdx].MaxReplicationLag = policy.WriterMaxReplicationLag

		readerActiveKey := serverKey{
			HostgroupID: pair.ReaderHostgroup,
			Hostname:    activeWriter.Hostname,
			Port:        activeWriter.Port,
		}
		if readerActiveIdx, foundReaderActive := desiredIndex[readerActiveKey]; foundReaderActive {
			desired.Servers[readerActiveIdx].Weight = policy.WriterWeight
			desired.Servers[readerActiveIdx].MaxReplicationLag = policy.WriterMaxReplicationLag
		}

		for _, readerRow := range runtimeOnlineByHostgroup[pair.ReaderHostgroup] {
			if readerRow.Hostname == activeWriter.Hostname && readerRow.Port == activeWriter.Port {
				continue
			}
			readerKey := serverKey{
				HostgroupID: pair.ReaderHostgroup,
				Hostname:    readerRow.Hostname,
				Port:        readerRow.Port,
			}
			readerIdx, foundReader := desiredIndex[readerKey]
			if !foundReader {
				continue
			}
			desired.Servers[readerIdx].Weight = policy.ReaderWeight
			desired.Servers[readerIdx].MaxReplicationLag = policy.ReaderMaxReplicationLag
		}
	}

	sortServers(desired.Servers)
	return desired
}

func buildDesiredRowFromRuntimeOrMain(key serverKey, runtime proxysqlsqlc.RuntimeMysqlServer, currentMainByKey map[serverKey]proxysqlsqlc.MysqlServer) proxysqlsqlc.UpsertMainMySQLServerParams {
	if row, exists := currentMainByKey[key]; exists {
		return proxysqlsqlc.UpsertMainMySQLServerParams{
			HostgroupID:       row.HostgroupID,
			Hostname:          row.Hostname,
			Port:              row.Port,
			Status:            row.Status,
			Weight:            row.Weight,
			MaxConnections:    row.MaxConnections,
			MaxReplicationLag: row.MaxReplicationLag,
			UseSsl:            row.UseSsl,
			Comment:           row.Comment,
		}
	}

	return proxysqlsqlc.UpsertMainMySQLServerParams{
		HostgroupID:       key.HostgroupID,
		Hostname:          runtime.Hostname,
		Port:              runtime.Port,
		Status:            runtime.Status,
		Weight:            runtime.Weight,
		MaxConnections:    runtime.MaxConnections,
		MaxReplicationLag: runtime.MaxReplicationLag,
		UseSsl:            runtime.UseSsl,
		Comment:           runtime.Comment,
	}
}
