package controller

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	mysqlv1alpha1 "github.com/njfiSHAYAN/mysql-operator/api/v1alpha1"
)

// computeStatus derives status from this pass's observation of MySQL.
// Messages contain counts, never raw MySQL errors: raw errors change every
// second ("attempt 7/8640") and would make every reconcile write status.
func computeStatus(c *mysqlv1alpha1.MySQLCluster, obs *observation) mysqlv1alpha1.MySQLClusterStatus {
	st := *c.Status.DeepCopy()
	st.ObservedGeneration = c.Generation
	// status.primary is the operator's record: set it only when confirmed
	// writable, never clear it when the primary is temporarily down.
	if obs.primaryWritable {
		st.Primary = obs.primary
	}

	var healthy, replicas, healthyReplicas int32
	for _, m := range obs.members {
		if m.healthy {
			healthy++
		}
		if m.name != obs.primary {
			replicas++
			if m.healthy {
				healthyReplicas++
			}
		}
	}
	st.ReadyReplicas = healthy
	gen := c.Generation
	desired := effectiveReplicas(c)

	ready := metav1.Condition{Type: mysqlv1alpha1.ConditionReady, ObservedGeneration: gen}
	switch {
	case obs.switching:
		ready.Status, ready.Reason = metav1.ConditionFalse, "SwitchoverInProgress"
		ready.Message = fmt.Sprintf("moving primary to %s", c.Spec.Primary)
	case !obs.primaryWritable:
		ready.Status, ready.Reason = metav1.ConditionFalse, "PrimaryUnavailable"
		ready.Message = fmt.Sprintf("primary %s is not writable", obs.primary)
	case healthy < desired:
		ready.Status, ready.Reason = metav1.ConditionFalse, "MembersNotReady"
		ready.Message = fmt.Sprintf("%d/%d members healthy", healthy, desired)
	default:
		ready.Status, ready.Reason = metav1.ConditionTrue, "AllReplicasHealthy"
		ready.Message = fmt.Sprintf("primary %s writable, %d/%d members healthy", obs.primary, healthy, desired)
	}
	meta.SetStatusCondition(&st.Conditions, ready)

	repl := metav1.Condition{Type: mysqlv1alpha1.ConditionReplicating, ObservedGeneration: gen}
	switch {
	case replicas == 0:
		repl.Status, repl.Reason, repl.Message = metav1.ConditionTrue, "NoReplicas", "cluster has no replicas"
	case healthyReplicas == replicas:
		repl.Status, repl.Reason = metav1.ConditionTrue, "AllReplicasReplicating"
		repl.Message = fmt.Sprintf("%d/%d replicas replicating", healthyReplicas, replicas)
	default:
		repl.Status, repl.Reason = metav1.ConditionFalse, "ReplicationDegraded"
		repl.Message = fmt.Sprintf("%d/%d replicas replicating", healthyReplicas, replicas)
	}
	meta.SetStatusCondition(&st.Conditions, repl)

	prog := metav1.Condition{Type: mysqlv1alpha1.ConditionProgressing, ObservedGeneration: gen}
	switch {
	case obs.switching:
		prog.Status, prog.Reason = metav1.ConditionTrue, "Switchover"
		prog.Message = fmt.Sprintf("moving primary to %s", c.Spec.Primary)
	case obs.outdated > 0:
		prog.Status, prog.Reason = metav1.ConditionTrue, "RollingUpdate"
		prog.Message = fmt.Sprintf("%d member(s) to restart with the new pod template", obs.outdated)
	case obs.storageExpanding > 0:
		prog.Status, prog.Reason = metav1.ConditionTrue, "ExpandingVolumes"
		prog.Message = fmt.Sprintf("%d volume(s) expanding to %s", obs.storageExpanding, c.Spec.Storage.Size.String())
	case obs.actions > 0:
		prog.Status, prog.Reason, prog.Message = metav1.ConditionTrue, "Reconciling", "operator applied changes"
	case healthy < desired:
		prog.Status, prog.Reason, prog.Message = metav1.ConditionTrue, "WaitingForMembers", "waiting for members to become healthy"
	default:
		prog.Status, prog.Reason, prog.Message = metav1.ConditionFalse, "Stable", "cluster matches spec"
	}
	meta.SetStatusCondition(&st.Conditions, prog)

	blocked := metav1.Condition{Type: mysqlv1alpha1.ConditionScaleDownBlocked, ObservedGeneration: gen}
	if desired != c.Spec.Replicas {
		blocked.Status, blocked.Reason = metav1.ConditionTrue, "PrimaryWouldBeRemoved"
		blocked.Message = fmt.Sprintf("primary %s would be removed by scaling to %d; switch the primary to an ordinal below %d first (spec.primary)",
			obs.primary, c.Spec.Replicas, c.Spec.Replicas)
	} else {
		blocked.Status, blocked.Reason, blocked.Message = metav1.ConditionFalse, "NotBlocked", "spec.replicas can be applied"
	}
	meta.SetStatusCondition(&st.Conditions, blocked)

	storage := metav1.Condition{Type: mysqlv1alpha1.ConditionStorageResizeRejected, ObservedGeneration: gen}
	if obs.storageRejected != "" {
		storage.Status, storage.Reason, storage.Message = metav1.ConditionTrue, "VolumeExpansionNotSupported", obs.storageRejected
	} else {
		storage.Status, storage.Reason, storage.Message = metav1.ConditionFalse, "NotRejected", "volumes match spec.storage.size or are expanding"
	}
	meta.SetStatusCondition(&st.Conditions, storage)

	return st
}

// updateStatus writes status only when it changed, through the status
// subresource. Problems are logged on change, not on every pass.
func (r *MySQLClusterReconciler) updateStatus(ctx context.Context, c *mysqlv1alpha1.MySQLCluster, obs *observation) error {
	newStatus := computeStatus(c, obs)
	if equality.Semantic.DeepEqual(c.Status, newStatus) {
		return nil
	}
	ready := meta.FindStatusCondition(newStatus.Conditions, mysqlv1alpha1.ConditionReady)
	logf.FromContext(ctx).Info("Status changed",
		"ready", ready.Status, "reason", ready.Reason,
		"readyReplicas", newStatus.ReadyReplicas, "problems", obs.problems)

	patch := client.MergeFrom(c.DeepCopy())
	c.Status = newStatus
	return r.Status().Patch(ctx, c, patch)
}

// setErrorStatus reports a reconcile error (e.g. missing root Secret,
// invalid mysqlConfig) as Ready=False so the user sees it in kubectl.
func (r *MySQLClusterReconciler) setErrorStatus(ctx context.Context, c *mysqlv1alpha1.MySQLCluster, reason string, err error) {
	patch := client.MergeFrom(c.DeepCopy())
	c.Status.ObservedGeneration = c.Generation
	meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{
		Type: mysqlv1alpha1.ConditionReady, Status: metav1.ConditionFalse,
		Reason: reason, Message: err.Error(), ObservedGeneration: c.Generation,
	})
	if perr := r.Status().Patch(ctx, c, patch); perr != nil {
		logf.FromContext(ctx).Error(perr, "Failed to write error status")
	}
}
