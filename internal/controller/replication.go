package controller

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	mysqlv1alpha1 "github.com/njfiSHAYAN/mysql-operator/api/v1alpha1"
	"github.com/njfiSHAYAN/mysql-operator/internal/mysql"
)

const (
	operatorUser        = "root"
	lagThresholdSeconds = 30
	statusTimeout       = 10 * time.Second
	actionTimeout       = 30 * time.Second
	cloneTimeout        = 15 * time.Minute
)

type credentials struct {
	root        string
	replication string
}

// member is one StatefulSet ordinal as the operator observed it this pass.
type member struct {
	name    string
	pod     *corev1.Pod
	client  mysql.Client
	status  *mysql.Status
	err     error
	healthy bool // serving its role correctly right now (feeds status)
}

func (m *member) reachable() bool { return m.status != nil }

// observation is the result of one replication pass. Phase 4 turns it into
// status conditions.
type observation struct {
	primary          string
	primaryWritable  bool
	members          []*member
	problems         []string
	actions          int
	outdated         int    // members still running an old pod template
	storageExpanding int    // PVCs whose volume is still smaller than spec
	storageRejected  string // non-empty: why storage.size cannot be applied
	switching        bool   // a switchover is in progress this pass
}

func (o *observation) problem(format string, args ...any) {
	o.problems = append(o.problems, fmt.Sprintf(format, args...))
}

// requeueAfter: MySQL changes produce no Kubernetes events, so we poll.
// Faster while converging, slow when healthy. Never a hot loop.
func (o *observation) requeueAfter() time.Duration {
	switch {
	case o.actions > 0:
		return 5 * time.Second
	case len(o.problems) > 0:
		return 10 * time.Second
	default:
		return 30 * time.Second
	}
}

// recordedPrimary is the member the operator considers primary.
func recordedPrimary(c *mysqlv1alpha1.MySQLCluster) string {
	if c.Status.Primary != "" {
		return c.Status.Primary
	}
	if c.Spec.Primary != "" {
		return c.Spec.Primary
	}
	return podName(c, 0)
}

func (r *MySQLClusterReconciler) reconcileReplication(ctx context.Context, c *mysqlv1alpha1.MySQLCluster) (*observation, error) {
	log := logf.FromContext(ctx)

	creds, err := r.loadCredentials(ctx, c)
	if err != nil {
		return nil, err
	}
	members, err := r.observeMembers(ctx, c, creds)
	if err != nil {
		return nil, err
	}
	defer func() {
		for _, m := range members {
			if m.client != nil {
				_ = m.client.Close()
			}
		}
	}()

	obs := &observation{primary: recordedPrimary(c), members: members}
	var primary *member
	for _, m := range members {
		if m.name == obs.primary {
			primary = m
		}
	}

	// 1. FENCE: nobody but the recorded primary may be writable.
	fenceFailed := false
	for _, m := range members {
		if m.name == obs.primary || !m.reachable() || m.status.ReadOnly {
			continue
		}
		log.Info("Fencing unexpected writable member", "member", m.name, "primary", obs.primary)
		actx, cancel := context.WithTimeout(ctx, actionTimeout)
		err := m.client.SetWritable(actx, false)
		cancel()
		if err != nil {
			fenceFailed = true
			obs.problem("could not fence %s: %v", m.name, err)
			continue
		}
		m.status.ReadOnly = true
		obs.actions++
	}

	// 2. The primary must be reachable. There is no automatic failover.
	if primary == nil || !primary.reachable() {
		obs.problem("primary %s is unreachable (no automatic failover)", obs.primary)
		return obs, nil
	}

	// 3. SAFETY: every replica's data must be contained in the primary's.
	errant := map[string]bool{}
	for _, m := range members {
		if m == primary || !m.reachable() {
			continue
		}
		actx, cancel := context.WithTimeout(ctx, statusTimeout)
		ok, err := primary.client.GTIDSubset(actx, m.status.GTIDExecuted, primary.status.GTIDExecuted)
		cancel()
		if err != nil || !ok {
			errant[m.name] = true
			obs.problem("%s has transactions that primary %s lacks (errant GTIDs or primary data loss)", m.name, primary.name)
		}
	}

	// SWITCHOVER: spec.primary names a different member than the record.
	if c.Spec.Primary != "" && c.Spec.Primary != obs.primary {
		var target *member
		for _, m := range members {
			if m.name == c.Spec.Primary {
				target = m
			}
		}
		handled, err := r.reconcileSwitchover(ctx, c, obs, primary, target, errant)
		if err != nil || handled {
			return obs, err
		}
	}

	// 4. PROMOTE the recorded primary if it is read-only and it is safe.
	switch {
	case !primary.status.ReadOnly:
		obs.primaryWritable = true
	case primary.status.Replica != nil:
		obs.problem("%s is recorded as primary but has a replication channel; not making it writable", primary.name)
	case fenceFailed:
		obs.problem("not making %s writable: another member could not be fenced", primary.name)
	case len(errant) > 0:
		obs.problem("not making %s writable: some members have data it lacks", primary.name)
	default:
		log.Info("Making primary writable", "member", primary.name)
		actx, cancel := context.WithTimeout(ctx, actionTimeout)
		err := primary.client.SetWritable(actx, true)
		cancel()
		if err != nil {
			obs.problem("could not make %s writable: %v", primary.name, err)
		} else {
			primary.status.ReadOnly = false
			obs.primaryWritable = true
			obs.actions++
		}
	}

	// 5. LABEL pods so the Services route correctly.
	for _, m := range members {
		role := RoleReplica
		if m == primary {
			role = ""
			if obs.primaryWritable {
				role = RolePrimary
				m.healthy = true
			}
		}
		if err := r.setRole(ctx, m.pod, role); err != nil {
			return obs, err
		}
	}

	// 6. REPLICAS: only when there is a healthy writable primary to follow.
	if !obs.primaryWritable {
		return obs, nil
	}
	primaryHost := podFQDN(c, primary.name)
	for _, m := range members {
		if m == primary || errant[m.name] {
			continue
		}
		if !m.reachable() {
			obs.problem("%s is unreachable: %v", m.name, m.err)
			continue
		}
		if err := r.reconcileReplica(ctx, obs, m, primary, primaryHost, creds); err != nil {
			return obs, err
		}
	}
	return obs, nil
}

func (r *MySQLClusterReconciler) reconcileReplica(ctx context.Context, obs *observation, m, primary *member, primaryHost string, creds *credentials) error {
	log := logf.FromContext(ctx)
	st := m.status
	rs := st.Replica

	needsClone := (rs == nil && st.GTIDExecuted == "" && primary.status.GTIDExecuted != "") ||
		(rs != nil && rs.LastIOErrno == mysql.ErrSourceFatalReadingBinlog)
	if needsClone {
		log.Info("Cloning data from primary", "member", m.name, "donor", primary.name)
		cctx, cancel := context.WithTimeout(ctx, cloneTimeout)
		err := m.client.Clone(cctx, primaryHost, ReplicationUser, creds.replication)
		cancel()
		if err != nil {
			obs.problem("clone of %s failed: %v", m.name, err)
			return nil
		}
		// mysqld must restart to use the cloned data. Kubernetes is the supervisor.
		log.Info("Restarting pod after clone", "member", m.name)
		if err := r.Delete(ctx, m.pod); client.IgnoreNotFound(err) != nil {
			return err
		}
		obs.actions++
		return nil
	}

	actx, cancel := context.WithTimeout(ctx, actionTimeout)
	defer cancel()
	switch {
	case rs == nil || rs.SourceHost != primaryHost:
		log.Info("Configuring replication", "member", m.name, "source", primary.name)
		if err := m.client.ConfigureReplication(actx, primaryHost, ReplicationUser, creds.replication); err != nil {
			obs.problem("configure replication on %s: %v", m.name, err)
			return nil
		}
		obs.actions++
	case rs.LastSQLErrno != 0:
		obs.problem("%s: replication SQL error %d: %s", m.name, rs.LastSQLErrno, rs.LastSQLError)
	case !rs.IORunning && !rs.SQLRunning:
		log.Info("Starting stopped replication", "member", m.name)
		if err := m.client.StartReplica(actx); err != nil {
			obs.problem("start replica on %s: %v", m.name, err)
			return nil
		}
		obs.actions++
	case !rs.IORunning || !rs.SQLRunning:
		obs.problem("%s: replication not fully running (IO=%t SQL=%t, IO error %d: %s)",
			m.name, rs.IORunning, rs.SQLRunning, rs.LastIOErrno, rs.LastIOError)
	case rs.LagSeconds != nil && *rs.LagSeconds > lagThresholdSeconds:
		obs.problem("%s is %ds behind %s", m.name, *rs.LagSeconds, primary.name)
	default:
		m.healthy = true
	}
	return nil
}

// observeMembers connects to every ordinal 0..replicas-1.
func (r *MySQLClusterReconciler) observeMembers(ctx context.Context, c *mysqlv1alpha1.MySQLCluster, creds *credentials) ([]*member, error) {
	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.InNamespace(c.Namespace), client.MatchingLabels(selectorLabels(c))); err != nil {
		return nil, err
	}
	byName := map[string]*corev1.Pod{}
	for i := range pods.Items {
		byName[pods.Items[i].Name] = &pods.Items[i]
	}

	n := int(effectiveReplicas(c))
	members := make([]*member, 0, n)
	for i := 0; i < int(n); i++ {
		m := &member{name: podName(c, i), pod: byName[podName(c, i)]}
		members = append(members, m)
		if m.pod == nil || m.pod.Status.PodIP == "" || !m.pod.DeletionTimestamp.IsZero() {
			m.err = fmt.Errorf("pod not running")
			continue
		}
		sctx, cancel := context.WithTimeout(ctx, statusTimeout)
		cl, err := r.MySQL(sctx, podFQDN(c, m.name), operatorUser, creds.root)
		if err == nil {
			m.status, err = cl.Status(sctx)
			if err != nil {
				_ = cl.Close()
			} else {
				m.client = cl
			}
		}
		cancel()
		m.err = err
	}
	return members, nil
}

func (r *MySQLClusterReconciler) loadCredentials(ctx context.Context, c *mysqlv1alpha1.MySQLCluster) (*credentials, error) {
	var own corev1.Secret
	if err := r.Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: credentialsSecretName(c)}, &own); err != nil {
		return nil, err
	}
	creds := &credentials{
		root:        string(own.Data[KeyRootPassword]),
		replication: string(own.Data[KeyReplicationPassword]),
	}
	if c.Spec.RootPasswordSecretRef != nil {
		var user corev1.Secret
		key := types.NamespacedName{Namespace: c.Namespace, Name: c.Spec.RootPasswordSecretRef.Name}
		if err := r.Get(ctx, key, &user); err != nil {
			return nil, err
		}
		creds.root = string(user.Data[KeyRootPassword])
	}
	if creds.root == "" || creds.replication == "" {
		return nil, fmt.Errorf("credentials incomplete")
	}
	return creds, nil
}

// setRole sets (or with role "" removes) the role label on a pod.
func (r *MySQLClusterReconciler) setRole(ctx context.Context, pod *corev1.Pod, role string) error {
	if pod == nil {
		return nil
	}
	cur, has := pod.Labels[LabelRole]
	if (role == "" && !has) || (role != "" && cur == role) {
		return nil
	}
	patch := client.MergeFrom(pod.DeepCopy())
	if role == "" {
		delete(pod.Labels, LabelRole)
	} else {
		if pod.Labels == nil {
			pod.Labels = map[string]string{}
		}
		pod.Labels[LabelRole] = role
	}
	return client.IgnoreNotFound(r.Patch(ctx, pod, patch))
}
