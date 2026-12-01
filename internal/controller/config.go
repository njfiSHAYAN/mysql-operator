package controller

import (
        "crypto/sha256"
        "encoding/hex"
        "fmt"
        "regexp"
        "sort"
        "strings"

        corev1 "k8s.io/api/core/v1"

        mysqlv1alpha1 "github.com/njfiSHAYAN/mysql-operator/api/v1alpha1"
)

// baseMyCnf holds settings the operator relies on. Users cannot override
// them (CEL rule on spec.mysqlConfig).
const baseMyCnf = `[mysqld]
# --- managed by mysql-operator ---
gtid_mode=ON
enforce_gtid_consistency=ON
log_bin=mysql-bin
log_replica_updates=ON
# Every member boots read-only. Only the operator makes one writable.
read_only=ON
super_read_only=ON
plugin_load_add=mysql_clone.so
relay_log_recovery=ON
skip_name_resolve=ON
binlog_expire_logs_seconds=604800
`

// init.sh runs in the init container: copies my.cnf and writes the
// per-pod identity (server_id from the StatefulSet ordinal).
const initScript = `#!/bin/bash
set -eu
ordinal="${HOSTNAME##*-}"
cp /mnt/config/my.cnf /etc/mysql/conf.d/10-operator.cnf
cat > /etc/mysql/conf.d/20-identity.cnf <<EOF
[mysqld]
server_id=$((100 + ordinal))
report_host=${HOSTNAME}.${HEADLESS_SERVICE}.${POD_NAMESPACE}.svc
EOF
`

// readiness.sh: "can this pod serve its role right now?"
// Role is inferred from MySQL, not from labels:
//
//      writable  -> primary: ready if it answers.
//      read-only -> replica: ready if IO+SQL threads run and lag <= LAG_MAX.
const readinessScript = `#!/bin/bash
set -u
LAG_MAX="${LAG_MAX:-30}"
export MYSQL_PWD="$(cat /etc/mysql-secrets/healthcheck-password 2>/dev/null)"
m() { mysql --protocol=TCP -h127.0.0.1 -uhealthchecker --connect-timeout=3 "$@"; }

ro="$(m -NBe 'SELECT @@global.super_read_only')" || exit 1
[ "$ro" = "0" ] && exit 0

st="$(m -e 'SHOW REPLICA STATUS\G')" || exit 1
io="$(echo "$st"  | awk '$1=="Replica_IO_Running:"    {print $2}')"
sql="$(echo "$st" | awk '$1=="Replica_SQL_Running:"   {print $2}')"
lag="$(echo "$st" | awk '$1=="Seconds_Behind_Source:" {print $2}')"

[ "$io" = "Yes" ] && [ "$sql" = "Yes" ] || exit 1
case "$lag" in ''|NULL) exit 1 ;; esac
[ "$lag" -le "$LAG_MAX" ] || exit 1
exit 0
`

var configKeyRe = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)

// renderMyCnf is deterministic (sorted keys) so the hash is stable.
// It rejects keys/values that could inject extra my.cnf lines,
// e.g. value "500\nsuper_read_only=OFF".
func renderMyCnf(c *mysqlv1alpha1.MySQLCluster) (string, error) {
        var b strings.Builder
        b.WriteString(baseMyCnf)
        if len(c.Spec.MySQLConfig) == 0 {
                return b.String(), nil
        }
        keys := make([]string, 0, len(c.Spec.MySQLConfig))
        for k := range c.Spec.MySQLConfig {
                keys = append(keys, k)
        }
        sort.Strings(keys)
        b.WriteString("# --- user mysqlConfig ---\n")
        for _, k := range keys {
                v := c.Spec.MySQLConfig[k]
                if !configKeyRe.MatchString(k) || strings.ContainsAny(v, "\r\n") {
                        return "", fmt.Errorf("invalid mysqlConfig entry %q", k)
                }
                fmt.Fprintf(&b, "%s=%s\n", k, v)
        }
        return b.String(), nil
}

func configMapData(c *mysqlv1alpha1.MySQLCluster) (map[string]string, error) {
        cnf, err := renderMyCnf(c)
        if err != nil {
                return nil, err
        }
        return map[string]string{
                "my.cnf":       cnf,
                "init.sh":      initScript,
                "readiness.sh": readinessScript,
        }, nil
}

// configHash covers every key, so a script change also rolls the pods.
func configHash(data map[string]string) string {
        keys := make([]string, 0, len(data))
        for k := range data {
                keys = append(keys, k)
        }
        sort.Strings(keys)
        h := sha256.New()
        for _, k := range keys {
                h.Write([]byte(k))
                h.Write([]byte{0})
                h.Write([]byte(data[k]))
                h.Write([]byte{0})
        }
        return hex.EncodeToString(h.Sum(nil))[:16]
}

func mutateConfigMap(c *mysqlv1alpha1.MySQLCluster, cm *corev1.ConfigMap) error {
        data, err := configMapData(c)
        if err != nil {
                return err
        }
        cm.Labels = commonLabels(c)
        cm.Data = data
        return nil
}