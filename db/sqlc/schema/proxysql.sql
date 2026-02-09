-- ProxySQL config tables snapshot (subset needed for agent reconciliation).

CREATE TABLE mysql_servers (
  hostgroup_id INT NOT NULL,
  hostname VARCHAR(255) NOT NULL,
  port INT NOT NULL,
  status VARCHAR(32) NOT NULL,
  weight INT NOT NULL,
  max_connections INT NOT NULL,
  max_replication_lag INT NOT NULL,
  use_ssl TINYINT NOT NULL,
  comment VARCHAR(512) NOT NULL,
  PRIMARY KEY (hostgroup_id, hostname, port)
);

CREATE TABLE runtime_mysql_servers (
  hostgroup_id INT NOT NULL,
  hostname VARCHAR(255) NOT NULL,
  port INT NOT NULL,
  status VARCHAR(32) NOT NULL,
  weight INT NOT NULL,
  max_connections INT NOT NULL,
  max_replication_lag INT NOT NULL,
  use_ssl TINYINT NOT NULL,
  comment VARCHAR(512) NOT NULL,
  PRIMARY KEY (hostgroup_id, hostname, port)
);

CREATE TABLE mysql_replication_hostgroups (
  writer_hostgroup INT NOT NULL,
  reader_hostgroup INT NOT NULL,
  max_writers INT NOT NULL,
  check_type VARCHAR(32) NOT NULL,
  comment VARCHAR(255) NOT NULL,
  PRIMARY KEY (writer_hostgroup, reader_hostgroup)
);

CREATE TABLE runtime_mysql_replication_hostgroups (
  writer_hostgroup INT NOT NULL,
  reader_hostgroup INT NOT NULL,
  max_writers INT NOT NULL,
  check_type VARCHAR(32) NOT NULL,
  comment VARCHAR(255) NOT NULL,
  PRIMARY KEY (writer_hostgroup, reader_hostgroup)
);

CREATE TABLE mysql_hostgroup_attributes (
  hostgroup_id INT NOT NULL,
  max_num_online_servers INT NULL,
  init_connect VARCHAR(512) NULL,
  PRIMARY KEY (hostgroup_id)
);

CREATE TABLE runtime_mysql_hostgroup_attributes (
  hostgroup_id INT NOT NULL,
  max_num_online_servers INT NULL,
  init_connect VARCHAR(512) NULL,
  PRIMARY KEY (hostgroup_id)
);

CREATE TABLE mysql_users (
  username VARCHAR(128) NOT NULL,
  backend TINYINT NOT NULL,
  password VARCHAR(512) NOT NULL,
  active TINYINT NOT NULL,
  frontend TINYINT NOT NULL,
  default_hostgroup INT NOT NULL,
  default_schema VARCHAR(128) NOT NULL,
  max_connections INT NOT NULL,
  PRIMARY KEY (username, backend)
);

CREATE TABLE runtime_mysql_users (
  username VARCHAR(128) NOT NULL,
  backend TINYINT NOT NULL,
  password VARCHAR(512) NOT NULL,
  active TINYINT NOT NULL,
  frontend TINYINT NOT NULL,
  default_hostgroup INT NOT NULL,
  default_schema VARCHAR(128) NOT NULL,
  max_connections INT NOT NULL,
  PRIMARY KEY (username, backend)
);

CREATE TABLE mysql_query_rules (
  rule_id INT NOT NULL,
  active TINYINT NOT NULL,
  username VARCHAR(128) NULL,
  schemaname VARCHAR(128) NULL,
  proxy_addr VARCHAR(255) NULL,
  digest VARCHAR(255) NULL,
  match_digest VARCHAR(255) NULL,
  destination_hostgroup INT NULL,
  cache_ttl INT NULL,
  apply TINYINT NOT NULL,
  comment VARCHAR(512) NOT NULL,
  PRIMARY KEY (rule_id)
);

CREATE TABLE runtime_mysql_query_rules (
  rule_id INT NOT NULL,
  active TINYINT NOT NULL,
  username VARCHAR(128) NULL,
  schemaname VARCHAR(128) NULL,
  proxy_addr VARCHAR(255) NULL,
  digest VARCHAR(255) NULL,
  match_digest VARCHAR(255) NULL,
  destination_hostgroup INT NULL,
  cache_ttl INT NULL,
  apply TINYINT NOT NULL,
  comment VARCHAR(512) NOT NULL,
  PRIMARY KEY (rule_id)
);
