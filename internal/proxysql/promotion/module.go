package promotion

import "fmt"

type Module string

const (
	ModuleMySQLServers               Module = "mysql_servers"
	ModuleMySQLReplicationHostgroups Module = "mysql_replication_hostgroups"
	ModuleMySQLHostgroupAttributes   Module = "mysql_hostgroup_attributes"
	ModuleMySQLUsers                 Module = "mysql_users"
	ModuleMySQLQueryRules            Module = "mysql_query_rules"
)

var DefaultModuleOrder = []Module{
	ModuleMySQLServers,
	ModuleMySQLReplicationHostgroups,
	ModuleMySQLHostgroupAttributes,
	ModuleMySQLUsers,
	ModuleMySQLQueryRules,
}

func (m Module) runtimeCommandTarget() (string, error) {
	switch m {
	case ModuleMySQLServers, ModuleMySQLReplicationHostgroups, ModuleMySQLHostgroupAttributes:
		return "mysql servers", nil
	case ModuleMySQLUsers:
		return "mysql users", nil
	case ModuleMySQLQueryRules:
		return "mysql query rules", nil
	default:
		return "", fmt.Errorf("unknown module %q", m)
	}
}
