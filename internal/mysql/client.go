// Package mysql is the operator's only way to talk to MySQL. The controller
// depends on the Client interface, so tests can replace it with a fake.
package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	gomysql "github.com/go-sql-driver/mysql"
)

// Port is the MySQL port on every member.
const Port = 3306

// MySQL error numbers the operator reacts to.
const (
	// ErrRestartServerFailed: clone finished, but mysqld has no supervisor to
	// restart it. Not a failure: in Kubernetes, the operator restarts the pod.
	ErrRestartServerFailed = 3707
	// ErrSourceFatalReadingBinlog: the source purged binlogs this replica
	// still needs. GTID auto-position cannot help; the replica must re-clone.
	ErrSourceFatalReadingBinlog = 13114
)

// ReplicaStatus is the subset of SHOW REPLICA STATUS the operator uses.
type ReplicaStatus struct {
	SourceHost   string
	IORunning    bool
	SQLRunning   bool
	LagSeconds   *int64 // nil when unknown (e.g. threads stopped)
	LastIOErrno  int
	LastIOError  string
	LastSQLErrno int
	LastSQLError string
}

// Status is what the operator observes on one member.
type Status struct {
	ServerUUID   string
	ReadOnly     bool           // @@super_read_only
	GTIDExecuted string         // newlines removed
	Replica      *ReplicaStatus // nil = no replication channel configured
}

// Client is everything the operator does on a MySQL member.
type Client interface {
	Status(ctx context.Context) (*Status, error)
	// SetWritable(true) makes this member a writable primary;
	// SetWritable(false) fences it (super_read_only=ON).
	SetWritable(ctx context.Context, writable bool) error
	// GTIDSubset reports whether every GTID in sub is also in super.
	GTIDSubset(ctx context.Context, sub, super string) (bool, error)
	// ConfigureReplication points this member at sourceHost with
	// SOURCE_AUTO_POSITION=1 and starts replication.
	ConfigureReplication(ctx context.Context, sourceHost, user, password string) error
	StartReplica(ctx context.Context) error
	// WaitForGTID blocks until this member has applied every GTID in set,
	// or timeout passes. It returns false on timeout.
	WaitForGTID(ctx context.Context, set string, timeout time.Duration) (bool, error)
	// ResetReplication stops replication and removes the channel:
	// this member no longer follows any source.
	ResetReplication(ctx context.Context) error
	// Clone replaces this member's data with a snapshot of donorHost.
	// A nil error means "clone done, mysqld must now be restarted".
	Clone(ctx context.Context, donorHost, user, password string) error
	Close() error
}

// Connector opens a Client to host. Tests inject a fake one.
type Connector func(ctx context.Context, host, user, password string) (Client, error)

type sqlClient struct {
	db *sql.DB
}

// Connect is the real Connector.
func Connect(ctx context.Context, host, user, password string) (Client, error) {
	cfg := gomysql.NewConfig()
	cfg.User = user
	cfg.Passwd = password
	cfg.Net = "tcp"
	cfg.Addr = fmt.Sprintf("%s:%d", host, Port)
	cfg.Timeout = 5 * time.Second // dial timeout
	cfg.TLSConfig = "preferred"   // encrypt if the server offers TLS
	// No ReadTimeout: CLONE can take minutes. Every call carries a context deadline.

	conn, err := gomysql.NewConnector(cfg)
	if err != nil {
		return nil, err
	}
	db := sql.OpenDB(conn)
	db.SetMaxOpenConns(1)
	db.SetConnMaxLifetime(time.Minute)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &sqlClient{db: db}, nil
}

func (c *sqlClient) Close() error { return c.db.Close() }

func (c *sqlClient) Status(ctx context.Context) (*Status, error) {
	s := &Status{}
	var ro int
	err := c.db.QueryRowContext(ctx,
		"SELECT @@server_uuid, @@global.super_read_only, @@global.gtid_executed",
	).Scan(&s.ServerUUID, &ro, &s.GTIDExecuted)
	if err != nil {
		return nil, fmt.Errorf("read server state: %w", err)
	}
	s.ReadOnly = ro == 1
	s.GTIDExecuted = strings.ReplaceAll(s.GTIDExecuted, "\n", "")

	s.Replica, err = c.replicaStatus(ctx)
	if err != nil {
		return nil, fmt.Errorf("read replica status: %w", err)
	}
	return s, nil
}

func (c *sqlClient) replicaStatus(ctx context.Context) (*ReplicaStatus, error) {
	rows, err := c.db.QueryContext(ctx, "SHOW REPLICA STATUS")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	if !rows.Next() {
		return nil, rows.Err() // zero rows: replication never configured
	}

	// SHOW REPLICA STATUS has ~50 columns; read them all by name.
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	vals := make([]sql.NullString, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		return nil, err
	}
	m := make(map[string]sql.NullString, len(cols))
	for i, col := range cols {
		m[col] = vals[i]
	}

	rs := &ReplicaStatus{
		SourceHost:   m["Source_Host"].String,
		IORunning:    m["Replica_IO_Running"].String == "Yes",
		SQLRunning:   m["Replica_SQL_Running"].String == "Yes",
		LastIOError:  m["Last_IO_Error"].String,
		LastSQLError: m["Last_SQL_Error"].String,
	}
	rs.LastIOErrno, _ = strconv.Atoi(m["Last_IO_Errno"].String)
	rs.LastSQLErrno, _ = strconv.Atoi(m["Last_SQL_Errno"].String)
	if v := m["Seconds_Behind_Source"]; v.Valid {
		if n, err := strconv.ParseInt(v.String, 10, 64); err == nil {
			rs.LagSeconds = &n
		}
	}
	return rs, rows.Err()
}

func (c *sqlClient) SetWritable(ctx context.Context, writable bool) error {
	// read_only=OFF also clears super_read_only;
	// super_read_only=ON also sets read_only.
	stmt := "SET GLOBAL super_read_only = ON"
	if writable {
		stmt = "SET GLOBAL read_only = OFF"
	}
	_, err := c.db.ExecContext(ctx, stmt)
	return err
}

func (c *sqlClient) GTIDSubset(ctx context.Context, sub, super string) (bool, error) {
	var ok int
	err := c.db.QueryRowContext(ctx, "SELECT GTID_SUBSET(?, ?)", sub, super).Scan(&ok)
	return ok == 1, err
}

func (c *sqlClient) ConfigureReplication(ctx context.Context, sourceHost, user, password string) error {
	// Errors are wrapped with a label, never the SQL: it contains the password.
	steps := []struct{ label, sql string }{
		{"stop replica", "STOP REPLICA"},
		{"change replication source", fmt.Sprintf(
			"CHANGE REPLICATION SOURCE TO SOURCE_HOST=%s, SOURCE_PORT=%d, "+
				"SOURCE_USER=%s, SOURCE_PASSWORD=%s, SOURCE_AUTO_POSITION=1, "+
				"SOURCE_SSL=1, GET_SOURCE_PUBLIC_KEY=1, "+
				"SOURCE_CONNECT_RETRY=10, SOURCE_RETRY_COUNT=8640",
			quote(sourceHost), Port, quote(user), quote(password))},
		{"start replica", "START REPLICA"},
	}
	for _, s := range steps {
		if _, err := c.db.ExecContext(ctx, s.sql); err != nil {
			return fmt.Errorf("%s: %w", s.label, err)
		}
	}
	return nil
}

func (c *sqlClient) StartReplica(ctx context.Context) error {
	_, err := c.db.ExecContext(ctx, "START REPLICA")
	return err
}

func (c *sqlClient) WaitForGTID(ctx context.Context, set string, timeout time.Duration) (bool, error) {
	var res int
	err := c.db.QueryRowContext(ctx, "SELECT WAIT_FOR_EXECUTED_GTID_SET(?, ?)",
		set, int(timeout.Seconds())).Scan(&res)
	return res == 0, err // 0 = applied, 1 = timeout
}

func (c *sqlClient) ResetReplication(ctx context.Context) error {
	for _, s := range []struct{ label, sql string }{
		{"stop replica", "STOP REPLICA"},
		{"reset replica all", "RESET REPLICA ALL"},
	} {
		if _, err := c.db.ExecContext(ctx, s.sql); err != nil {
			return fmt.Errorf("%s: %w", s.label, err)
		}
	}
	return nil
}

func (c *sqlClient) Clone(ctx context.Context, donorHost, user, password string) error {
	donor := fmt.Sprintf("%s:%d", donorHost, Port)
	if _, err := c.db.ExecContext(ctx, "SET GLOBAL clone_valid_donor_list = "+quote(donor)); err != nil {
		return fmt.Errorf("set clone_valid_donor_list: %w", err)
	}
	_, err := c.db.ExecContext(ctx, fmt.Sprintf(
		"CLONE INSTANCE FROM %s@%s:%d IDENTIFIED BY %s",
		quote(user), quote(donorHost), Port, quote(password)))
	if err == nil {
		return nil
	}
	// 3707: clone done, no supervisor to restart mysqld -> our job.
	var me *gomysql.MySQLError
	if errors.As(err, &me) && me.Number == ErrRestartServerFailed {
		return nil
	}
	// Connection dropped: mysqld went down to restart after the clone.
	if errors.Is(err, gomysql.ErrInvalidConn) || errors.Is(err, driver.ErrBadConn) {
		return nil
	}
	return fmt.Errorf("clone instance: %w", err)
}

// quote makes a SQL string literal. Admin statements like CHANGE REPLICATION
// SOURCE cannot use placeholders, so values are escaped instead.
func quote(s string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(s) + "'"
}
