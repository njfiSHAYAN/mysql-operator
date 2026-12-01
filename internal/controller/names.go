package controller

import (
	"fmt"
	"strconv"
	"strings"

	mysqlv1alpha1 "github.com/njfiSHAYAN/mysql-operator/api/v1alpha1"
)

const (
	mysqlPort = 3306

	LabelName      = "app.kubernetes.io/name"
	LabelInstance  = "app.kubernetes.io/instance"
	LabelManagedBy = "app.kubernetes.io/managed-by"
	// LabelRole is set on pods by the operator (never by the StatefulSet).
	// The -primary and -replicas Services select on it.
	LabelRole = "mysql.homework.dev/role"

	RolePrimary = "primary"
	RoleReplica = "replica"

	// AnnotationConfigHash on the pod template changes whenever the
	// ConfigMap content changes, which marks pods as outdated.
	AnnotationConfigHash = "mysql.homework.dev/config-hash"

	KeyRootPassword        = "root-password"
	KeyReplicationPassword = "replication-password"
	KeyHealthcheckPassword = "healthcheck-password"

	ReplicationUser = "repl"
	HealthcheckUser = "healthchecker"
)

func headlessServiceName(c *mysqlv1alpha1.MySQLCluster) string { return c.Name }
func primaryServiceName(c *mysqlv1alpha1.MySQLCluster) string  { return c.Name + "-primary" }
func replicasServiceName(c *mysqlv1alpha1.MySQLCluster) string { return c.Name + "-replicas" }
func credentialsSecretName(c *mysqlv1alpha1.MySQLCluster) string {
	return c.Name + "-credentials"
}
func configMapName(c *mysqlv1alpha1.MySQLCluster) string { return c.Name + "-config" }

// rootPasswordSecretName is the user's Secret if given, else ours.
func rootPasswordSecretName(c *mysqlv1alpha1.MySQLCluster) string {
	if c.Spec.RootPasswordSecretRef != nil && c.Spec.RootPasswordSecretRef.Name != "" {
		return c.Spec.RootPasswordSecretRef.Name
	}
	return credentialsSecretName(c)
}

func podName(c *mysqlv1alpha1.MySQLCluster, ordinal int) string {
	return fmt.Sprintf("%s-%d", c.Name, ordinal)
}

// podFQDN is the stable DNS name the headless Service gives each pod.
func podFQDN(c *mysqlv1alpha1.MySQLCluster, pod string) string {
	return fmt.Sprintf("%s.%s.%s.svc", pod, headlessServiceName(c), c.Namespace)
}

// selectorLabels never change for the life of the cluster: a StatefulSet
// selector is immutable, so the role label must NOT be in here.
func selectorLabels(c *mysqlv1alpha1.MySQLCluster) map[string]string {
	return map[string]string{
		LabelName:     "mysql",
		LabelInstance: c.Name,
	}
}

func commonLabels(c *mysqlv1alpha1.MySQLCluster) map[string]string {
	l := selectorLabels(c)
	l[LabelManagedBy] = "mysql-operator"
	return l
}

// ordinalOf returns the StatefulSet ordinal of a pod name, or -1.
func ordinalOf(c *mysqlv1alpha1.MySQLCluster, pod string) int {
	prefix := c.Name + "-"
	if !strings.HasPrefix(pod, prefix) {
		return -1
	}
	n, err := strconv.Atoi(strings.TrimPrefix(pod, prefix))
	if err != nil {
		return -1
	}
	return n
}

// effectiveReplicas is spec.replicas, except that a scale-down never removes
// the primary: a StatefulSet always deletes the highest ordinals first.
func effectiveReplicas(c *mysqlv1alpha1.MySQLCluster) int32 {
	n := c.Spec.Replicas
	if ord := ordinalOf(c, recordedPrimary(c)); ord >= int(n) {
		return int32(ord + 1)
	}
	return n
}
