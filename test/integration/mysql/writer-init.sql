CREATE USER IF NOT EXISTS 'agent'@'%' IDENTIFIED WITH caching_sha2_password BY 'agentpass';
GRANT SELECT ON mysql.* TO 'agent'@'%';
GRANT SELECT ON performance_schema.* TO 'agent'@'%';

CREATE USER IF NOT EXISTS 'app_user'@'%' IDENTIFIED WITH caching_sha2_password BY 'app_user_pass';
GRANT ALL PRIVILEGES ON appdb.* TO 'app_user'@'%';

CREATE USER IF NOT EXISTS 'repl'@'%' IDENTIFIED WITH caching_sha2_password BY 'replpass';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'repl'@'%';

FLUSH PRIVILEGES;
