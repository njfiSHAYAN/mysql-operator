package controller

import (
	"context"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	mysqlv1alpha1 "github.com/njfiSHAYAN/mysql-operator/api/v1alpha1"
)

const switchoverWaitTimeout = 20 * time.Second

// reconcileSwitchover moves the primary role from the recorded primary (old)
// to spec.primary (target). Every step is derived from MySQL's state, so a
// crash at any point is finished by the next pass:
//
//  1. remove role=primary from old     (Service stops routing new writes)
//  2. fence old: super_read_only=ON     (nobody can write anywhere)
//  3. wait until target applied every GTID of old
//  4. target: STOP REPLICA; RESET REPLICA ALL
//  5. record status.primary = target    (before it becomes writable)
//
// It never makes anything writable: the normal flow then promotes target and
// repoints the other members, with all its safety checks.
//
// handled=false means the switchover cannot proceed; the caller runs the
// normal flow, which keeps (or restores) old as primary.
func (r *MySQLClusterReconciler) reconcileSwitchover(ctx context.Context, c *mysqlv1alpha1.MySQLCluster,
	obs *observation, old, target *member, errant map[string]bool) (bool, error) {
	log := logf.FromContext(ctx)

	if old == nil || !old.reachable() {
		obs.problem("switchover to %s blocked: current primary %s is unreachable (switchover is not failover)", c.Spec.Primary, obs.primary)
		return false, nil
	}
	if target == nil || !target.reachable() {
		obs.problem("switchover to %s blocked: target is unreachable", c.Spec.Primary)
		return false, nil
	}
	if errant[target.name] {
		obs.problem("switchover to %s blocked: target has transactions %s lacks", target.name, old.name)
		return false, nil
	}
	rs := target.status.Replica
	if rs != nil && rs.LastSQLErrno != 0 {
		obs.problem("switchover to %s blocked: target has replication SQL error %d", target.name, rs.LastSQLErrno)
		return false, nil
	}
	// Before fencing, the target must be a healthy, caught-up replica:
	// the write outage lasts as long as the catch-up.
	if !old.status.ReadOnly {
		if rs == nil || !rs.IORunning || !rs.SQLRunning || rs.LagSeconds == nil || *rs.LagSeconds > lagThresholdSeconds {
			obs.problem("switchover to %s waiting: target is not a healthy, caught-up replica", target.name)
			return false, nil
		}
	}
	obs.switching = true

	// 1. Stop routing new connections to old.
	if err := r.setRole(ctx, old.pod, ""); err != nil {
		return true, err
	}

	// 2. Fence old.
	if !old.status.ReadOnly {
		log.Info("Switchover: fencing old primary", "member", old.name, "target", target.name)
		actx, cancel := context.WithTimeout(ctx, actionTimeout)
		err := old.client.SetWritable(actx, false)
		cancel()
		if err != nil {
			obs.problem("switchover: could not fence %s: %v", old.name, err)
			return true, nil
		}
		old.status.ReadOnly = true
		obs.actions++
	}

	// 3. Old's GTID set is final now; the target must have applied all of it.
	sctx, cancel := context.WithTimeout(ctx, statusTimeout)
	final, err := old.client.Status(sctx)
	cancel()
	if err != nil {
		obs.problem("switchover: could not read %s: %v", old.name, err)
		return true, nil
	}
	wctx, cancel := context.WithTimeout(ctx, switchoverWaitTimeout+5*time.Second)
	caughtUp, err := target.client.WaitForGTID(wctx, final.GTIDExecuted, switchoverWaitTimeout)
	cancel()
	if err != nil || !caughtUp {
		obs.problem("switchover: %s has not applied all transactions of %s yet", target.name, old.name)
		return true, nil
	}

	// 4. The target stops following old.
	if target.status.Replica != nil {
		log.Info("Switchover: detaching target from old primary", "member", target.name)
		actx, cancel := context.WithTimeout(ctx, actionTimeout)
		err := target.client.ResetReplication(actx)
		cancel()
		if err != nil {
			obs.problem("switchover: could not reset replication on %s: %v", target.name, err)
			return true, nil
		}
		target.status.Replica = nil
		obs.actions++
	}

	// 5. Record the new primary BEFORE it becomes writable.
	log.Info("Switchover: recording new primary", "from", old.name, "to", target.name)
	patch := client.MergeFrom(c.DeepCopy())
	c.Status.Primary = target.name
	if err := r.Status().Patch(ctx, c, patch); err != nil {
		return true, err
	}
	obs.primary = target.name
	obs.actions++
	return true, nil
}
