package mysqlsource

import (
	"errors"
	"strings"

	"github.com/go-sql-driver/mysql"
)

type ConnectionConfig struct {
	DSNTemplate string
	Username    string
	Password    string
	Database    string
}

func BuildDSNTemplate(cfg ConnectionConfig) (template string, enabled bool, err error) {
	template = strings.TrimSpace(cfg.DSNTemplate)
	if template != "" {
		if !strings.Contains(template, "%s") || !strings.Contains(template, "%d") {
			return "", false, errors.New("mysql source dsn template must include %s host and %d port placeholders")
		}
		return template, true, nil
	}

	username := strings.TrimSpace(cfg.Username)
	password := cfg.Password
	database := strings.TrimSpace(cfg.Database)

	hasUsername := username != ""
	hasPassword := password != ""
	if !hasUsername && !hasPassword {
		return "", false, nil
	}
	if !hasUsername || !hasPassword {
		return "", false, errors.New("mysql source username and password must both be set when dsn_template is empty")
	}
	if database == "" {
		database = "mysql"
	}

	dsnCfg := mysql.NewConfig()
	dsnCfg.User = username
	dsnCfg.Passwd = password
	dsnCfg.Net = "tcp"
	dsnCfg.Addr = "%s:%d"
	dsnCfg.DBName = database
	return dsnCfg.FormatDSN(), true, nil
}
