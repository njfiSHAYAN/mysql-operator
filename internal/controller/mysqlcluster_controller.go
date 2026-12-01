package controller

import (
	"context"
	"fmt"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/njfiSHAYAN/mysql-operator/internal/mysql"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	mysqlv1alpha1 "github.com/njfiSHAYAN/mysql-operator/api/v1alpha1"
)

// MySQLClusterReconciler reconciles a MySQLCluster object
type MySQLClusterReconciler struct {
	client.Client
	Scheme *runtime.Scheme
	// MySQL opens connections to members. Tests inject a fake.
	MySQL mysql.Connector
}

// +kubebuilder:rbac:groups=mysql.homework.dev,resources=mysqlclusters,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=mysql.homework.dev,resources=mysqlclusters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=mysql.homework.dev,resources=mysqlclusters/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services;configmaps;secrets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;update;patch;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=storage.k8s.io,resources=storageclasses,verbs=get;list;watch

// Reconcile is level-triggered: it re-reads the whole world every time and
// makes the smallest change toward the desired state. Every step is
// "check, then act only if needed", so it is safe to run any number of times
// and to be interrupted at any point.
func (r *MySQLClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var cluster mysqlv1alpha1.MySQLCluster
	if err := r.Get(ctx, req.NamespacedName, &cluster); err != nil {
		// Not found: the cluster was deleted. Owned objects are garbage-collected.
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !cluster.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	sts, err := r.reconcileResources(ctx, &cluster)
	if err != nil {
		r.setErrorStatus(ctx, &cluster, "ReconcileError", err)
		return ctrl.Result{}, err
	}

	obs, err := r.reconcileReplication(ctx, &cluster)
	if err != nil {
		r.setErrorStatus(ctx, &cluster, "ReconcileError", err)
		return ctrl.Result{}, err
	}

	if err := r.reconcileRollout(ctx, sts, obs); err != nil {
		r.setErrorStatus(ctx, &cluster, "ReconcileError", err)
		return ctrl.Result{}, err
	}

	if err := r.reconcileStorage(ctx, &cluster, obs); err != nil {
		r.setErrorStatus(ctx, &cluster, "ReconcileError", err)
		return ctrl.Result{}, err
	}

	if err := r.updateStatus(ctx, &cluster, obs); err != nil {
		return ctrl.Result{}, err
	}

	log.V(1).Info("Reconciled", "requeueAfter", obs.requeueAfter())
	return ctrl.Result{RequeueAfter: obs.requeueAfter()}, nil
}

// reconcileResources creates or updates every Kubernetes object the cluster
// needs, in dependency order: pods mount the Secret and ConfigMap, so the
// StatefulSet comes last.
func (r *MySQLClusterReconciler) reconcileResources(ctx context.Context, c *mysqlv1alpha1.MySQLCluster) (*appsv1.StatefulSet, error) {
	// 1. Credentials Secret (generated passwords, never rotated by us).
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: credentialsSecretName(c), Namespace: c.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, secret, func() error {
		if err := mutateCredentialsSecret(c, secret); err != nil {
			return err
		}
		return r.setSecretOwnership(c, secret)
	}); err != nil {
		return nil, fmt.Errorf("credentials secret: %w", err)
	}

	// 1b. A user-supplied root Secret must exist and have the key.
	if c.Spec.RootPasswordSecretRef != nil {
		var s corev1.Secret
		key := types.NamespacedName{Namespace: c.Namespace, Name: c.Spec.RootPasswordSecretRef.Name}
		if err := r.Get(ctx, key, &s); err != nil {
			return nil, fmt.Errorf("root password secret %q: %w", key.Name, err)
		}
		if len(s.Data[KeyRootPassword]) == 0 {
			return nil, fmt.Errorf("root password secret %q has no key %q", key.Name, KeyRootPassword)
		}
	}

	// 2. ConfigMap (my.cnf + scripts). Its hash goes on the pod template.
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: configMapName(c), Namespace: c.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, cm, func() error {
		if err := mutateConfigMap(c, cm); err != nil {
			return err
		}
		return controllerutil.SetControllerReference(c, cm, r.Scheme)
	}); err != nil {
		return nil, fmt.Errorf("configmap: %w", err)
	}
	cfgHash := configHash(cm.Data)

	// 3. Services.
	headless := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: headlessServiceName(c), Namespace: c.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, headless, func() error {
		mutateHeadlessService(c, headless)
		return controllerutil.SetControllerReference(c, headless, r.Scheme)
	}); err != nil {
		return nil, fmt.Errorf("headless service: %w", err)
	}

	for _, role := range []string{RolePrimary, RoleReplica} {
		name := primaryServiceName(c)
		if role == RoleReplica {
			name = replicasServiceName(c)
		}
		svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: c.Namespace}}
		if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, svc, func() error {
			mutateRoleService(c, svc, role)
			return controllerutil.SetControllerReference(c, svc, r.Scheme)
		}); err != nil {
			return nil, fmt.Errorf("service %s: %w", name, err)
		}
	}

	// 4. StatefulSet.
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: c.Name, Namespace: c.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, sts, func() error {
		if err := mutateStatefulSet(c, sts, cfgHash); err != nil {
			return err
		}
		return controllerutil.SetControllerReference(c, sts, r.Scheme)
	}); err != nil {
		return nil, fmt.Errorf("statefulset: %w", err)
	}

	return sts, nil
}

// setSecretOwnership: with deletionPolicy=Retain the Secret has no owner, so
// it survives deletion of the cluster together with the PVCs whose MySQL
// users depend on these passwords.
func (r *MySQLClusterReconciler) setSecretOwnership(c *mysqlv1alpha1.MySQLCluster, s *corev1.Secret) error {
	if c.Spec.DeletionPolicy == mysqlv1alpha1.DeletionPolicyDelete {
		return controllerutil.SetControllerReference(c, s, r.Scheme)
	}
	if metav1.IsControlledBy(s, c) {
		return controllerutil.RemoveControllerReference(c, s, r.Scheme)
	}
	return nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *MySQLClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&mysqlv1alpha1.MySQLCluster{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Owns(&appsv1.StatefulSet{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.ConfigMap{}).
		Owns(&corev1.Secret{}).
		// Pods are owned by the StatefulSet, not by us: map them by label.
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(podToCluster)).
		Named("mysqlcluster").
		Complete(r)
}

// podToCluster enqueues the MySQLCluster a pod belongs to, so a pod restart
// is handled immediately instead of at the next poll.
func podToCluster(_ context.Context, obj client.Object) []reconcile.Request {
	l := obj.GetLabels()
	if l[LabelName] != "mysql" || l[LabelInstance] == "" {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{
		Namespace: obj.GetNamespace(), Name: l[LabelInstance],
	}}}
}
