package controller

import (
	"context"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// reconcileRollout applies pod-template changes (e.g. mysqlConfig) under
// updateStrategy OnDelete: the operator deletes one outdated pod at a time,
// replicas first and the primary last, and only while every member is healthy.
func (r *MySQLClusterReconciler) reconcileRollout(ctx context.Context, sts *appsv1.StatefulSet, obs *observation) error {
	// Never restart pods while the primary role is moving.
	if obs.switching {
		return nil
	}
	// updateRevision is computed asynchronously by the StatefulSet controller.
	// Until it has seen our latest template, the revision may be stale.
	if sts.Status.ObservedGeneration < sts.Generation || sts.Status.UpdateRevision == "" {
		return nil
	}

	var outdatedReplicas []*member
	var outdatedPrimary *member
	for _, m := range obs.members {
		if m.pod == nil || m.pod.Labels[appsv1.ControllerRevisionHashLabelKey] == sts.Status.UpdateRevision {
			continue
		}
		if m.name == obs.primary {
			outdatedPrimary = m
		} else {
			outdatedReplicas = append(outdatedReplicas, m)
		}
	}
	obs.outdated = len(outdatedReplicas)
	if outdatedPrimary != nil {
		obs.outdated++
	}
	if obs.outdated == 0 {
		return nil
	}

	// One member at a time: never restart a member while another one is
	// still recovering, and never in a pass that already changed something.
	if obs.actions > 0 {
		return nil
	}
	for _, m := range obs.members {
		if !m.healthy || !podReady(m.pod) {
			return nil
		}
	}

	// Replicas first (highest ordinal first), the primary last.
	target := outdatedPrimary
	if n := len(outdatedReplicas); n > 0 {
		target = outdatedReplicas[n-1]
	}
	logf.FromContext(ctx).Info("Restarting pod to apply new pod template",
		"member", target.name, "primary", target == outdatedPrimary)
	if err := r.Delete(ctx, target.pod); client.IgnoreNotFound(err) != nil {
		return err
	}
	obs.actions++
	return nil
}

// podReady is the kubelet's view: the readiness probe passed, so the pod is
// back in its Service endpoints. MySQL can already report "replicating"
// a few seconds earlier; the rollout must wait for both.
func podReady(p *corev1.Pod) bool {
	if p == nil {
		return false
	}
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}
