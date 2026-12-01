package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	mysqlv1alpha1 "github.com/njfiSHAYAN/mysql-operator/api/v1alpha1"
)

// reconcileStorage grows every data PVC of the cluster to spec.storage.size.
// volumeClaimTemplates are immutable, so PVCs are patched one by one. If the
// StorageClass does not allow expansion, nothing is patched and the reason is
// reported as the StorageResizeRejected condition: never silently ignored.
func (r *MySQLClusterReconciler) reconcileStorage(ctx context.Context, c *mysqlv1alpha1.MySQLCluster, obs *observation) error {
	var pvcs corev1.PersistentVolumeClaimList
	if err := r.List(ctx, &pvcs, client.InNamespace(c.Namespace), client.MatchingLabels(selectorLabels(c))); err != nil {
		return err
	}
	want := c.Spec.Storage.Size

	for i := range pvcs.Items {
		pvc := &pvcs.Items[i]
		requested := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
		if requested.Cmp(want) >= 0 {
			// Request already large enough; is the volume itself done growing?
			if capacity, ok := pvc.Status.Capacity[corev1.ResourceStorage]; ok && capacity.Cmp(want) < 0 {
				obs.storageExpanding++
			}
			continue
		}

		scName := ptr.Deref(pvc.Spec.StorageClassName, "")
		var sc storagev1.StorageClass
		if err := r.Get(ctx, types.NamespacedName{Name: scName}, &sc); err != nil {
			if apierrors.IsNotFound(err) {
				obs.storageRejected = fmt.Sprintf("StorageClass %q of PVC %s not found", scName, pvc.Name)
				return nil
			}
			return err
		}
		if sc.AllowVolumeExpansion == nil || !*sc.AllowVolumeExpansion {
			obs.storageRejected = fmt.Sprintf(
				"StorageClass %q does not allow volume expansion: volumes stay at %s, spec requests %s",
				scName, requested.String(), want.String())
			return nil
		}

		logf.FromContext(ctx).Info("Expanding PVC", "pvc", pvc.Name, "from", requested.String(), "to", want.String())
		patch := client.MergeFrom(pvc.DeepCopy())
		pvc.Spec.Resources.Requests[corev1.ResourceStorage] = want
		if err := r.Patch(ctx, pvc, patch); err != nil {
			return fmt.Errorf("expand pvc %s: %w", pvc.Name, err)
		}
		obs.storageExpanding++
		obs.actions++
	}
	return nil
}
