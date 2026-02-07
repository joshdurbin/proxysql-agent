package consul

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

var validCheckTypes = map[string]struct{}{
	"read_only":                  {},
	"super_read_only":            {},
	"innodb_read_only":           {},
	"read_only|innodb_read_only": {},
	"read_only|super_read_only":  {},
}

type DBServiceMetadata struct {
	Cluster           string
	Weight            int
	MaxConnections    int
	MaxReplicationLag int
	CheckType         string
	MaxWritersInGroup int
	Status            string
	UseSSL            bool
	MaintenanceMode   bool
	RolePreference    string
	CapacityClass     string
	Zone              string
}

func ParseDBServiceMetadata(serviceMeta, nodeMeta map[string]string) (DBServiceMetadata, error) {
	lookup := func(key string) string {
		if value, ok := serviceMeta[key]; ok {
			return strings.TrimSpace(value)
		}
		if value, ok := nodeMeta[key]; ok {
			return strings.TrimSpace(value)
		}
		return ""
	}

	var errs []string
	meta := DBServiceMetadata{
		CheckType:         "read_only",
		MaxWritersInGroup: 1,
		Status:            "ONLINE",
	}

	meta.Cluster = lookup("cluster")
	if meta.Cluster == "" {
		errs = append(errs, "missing metadata key: cluster")
	}

	weight, err := parsePositiveInt(lookup("weight"), "weight")
	if err != nil {
		errs = append(errs, err.Error())
	} else {
		meta.Weight = weight
	}

	maxConns, err := parsePositiveInt(lookup("max_connections"), "max_connections")
	if err != nil {
		errs = append(errs, err.Error())
	} else {
		meta.MaxConnections = maxConns
	}

	maxLag, err := parseNonNegativeInt(lookup("max_replication_lag"), "max_replication_lag")
	if err != nil {
		errs = append(errs, err.Error())
	} else {
		meta.MaxReplicationLag = maxLag
	}

	checkType := strings.ToLower(strings.TrimSpace(lookup("check_type")))
	if checkType != "" {
		if _, ok := validCheckTypes[checkType]; !ok {
			errs = append(errs, "invalid check_type: "+checkType)
		} else {
			meta.CheckType = checkType
		}
	}

	if raw := lookup("max_writers_in_group"); raw != "" {
		parsed, parsedErr := parsePositiveInt(raw, "max_writers_in_group")
		if parsedErr != nil {
			errs = append(errs, parsedErr.Error())
		} else {
			meta.MaxWritersInGroup = parsed
		}
	}

	if raw := lookup("status"); raw != "" {
		meta.Status = raw
	}
	if raw := lookup("use_ssl"); raw != "" {
		parsed, parsedErr := parseBool(raw, "use_ssl")
		if parsedErr != nil {
			errs = append(errs, parsedErr.Error())
		} else {
			meta.UseSSL = parsed
		}
	}
	if raw := lookup("maintenance_mode"); raw != "" {
		parsed, parsedErr := parseBool(raw, "maintenance_mode")
		if parsedErr != nil {
			errs = append(errs, parsedErr.Error())
		} else {
			meta.MaintenanceMode = parsed
		}
	}
	meta.RolePreference = lookup("role_preference")
	meta.CapacityClass = lookup("capacity_class")
	meta.Zone = lookup("zone")
	if meta.Zone == "" {
		meta.Zone = lookup("az")
	}

	if len(errs) > 0 {
		return DBServiceMetadata{}, errors.New(strings.Join(errs, "; "))
	}
	return meta, nil
}

func parsePositiveInt(raw, key string) (int, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, fmt.Errorf("missing metadata key: %s", key)
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid integer for %s: %q", key, raw)
	}
	if value <= 0 {
		return 0, fmt.Errorf("%s must be greater than zero", key)
	}
	return value, nil
}

func parseNonNegativeInt(raw, key string) (int, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, fmt.Errorf("missing metadata key: %s", key)
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid integer for %s: %q", key, raw)
	}
	if value < 0 {
		return 0, fmt.Errorf("%s must be greater than or equal to zero", key)
	}
	return value, nil
}

func parseBool(raw, key string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "y":
		return true, nil
	case "0", "false", "no", "n":
		return false, nil
	default:
		return false, fmt.Errorf("invalid boolean for %s: %q", key, raw)
	}
}
