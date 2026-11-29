/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import (
        corev1 "k8s.io/api/core/v1"
        "k8s.io/apimachinery/pkg/api/resource"
        metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
        "k8s.io/apimachinery/pkg/runtime"
)

// DeletionPolicy controls what happens to data when the MySQLCluster is deleted.
// +kubebuilder:validation:Enum=Retain;Delete
type DeletionPolicy string

const (
        // DeletionPolicyRetain keeps PVCs and the credentials Secret (default).
        DeletionPolicyRetain DeletionPolicy = "Retain"
        // DeletionPolicyDelete removes PVCs and the generated Secret with the cluster.
        DeletionPolicyDelete DeletionPolicy = "Delete"
)

// Condition types reported in status.conditions.
const (
        ConditionReady       = "Ready"
        ConditionReplicating = "Replicating"
        ConditionProgressing = "Progressing"
)

// StorageSpec describes the per-member persistent volume.
// +kubebuilder:validation:XValidation:rule="has(self.storageClassName) == has(oldSelf.storageClassName) && (!has(self.storageClassName) || self.storageClassName == oldSelf.storageClassName)",message="storageClassName is immutable"
type StorageSpec struct {
        // Size of each member's data volume. Can grow (if the StorageClass allows
        // volume expansion) but never shrink.
        // +kubebuilder:validation:XValidation:rule="quantity(string(self)).compareTo(quantity(string(oldSelf))) >= 0",message="storage size cannot be decreased"
        Size resource.Quantity `json:"size"`

        // StorageClassName for the data PVCs. Empty means the cluster default.
        // +optional
        StorageClassName *string `json:"storageClassName,omitempty"`
}

// MySQLClusterSpec defines the desired state of MySQLCluster.
type MySQLClusterSpec struct {
        // Version is the mysql image tag. Pinned to the 8.4 LTS line.
        // +kubebuilder:validation:Pattern=`^8\.4\.[0-9]+$`
        Version string `json:"version"`

        // Replicas is the total member count: 1 primary + (replicas-1) replicas.
        // +kubebuilder:validation:Minimum=1
        // +kubebuilder:validation:Maximum=9
        // +kubebuilder:default=3
        // +optional
        Replicas int32 `json:"replicas,omitempty"`

        Storage StorageSpec `json:"storage"`

        // Resources for the mysql container.
        // +optional
        Resources corev1.ResourceRequirements `json:"resources,omitempty"`

        // RootPasswordSecretRef points to a Secret with key "root-password".
        // If absent, the operator generates <name>-credentials.
        // +optional
        RootPasswordSecretRef *corev1.LocalObjectReference `json:"rootPasswordSecretRef,omitempty"`

        // MySQLConfig entries are merged into my.cnf [mysqld]. Keys the operator
        // manages for correctness cannot be overridden.
        // +kubebuilder:validation:XValidation:rule="self.all(k, !(k.replace('-', '_') in ['server_id','gtid_mode','enforce_gtid_consistency','read_only','super_read_only','log_bin','skip_log_bin','report_host','datadir','plugin_load_add','binlog_format']))",message="mysqlConfig must not set operator-managed keys"
        // +kubebuilder:validation:MaxProperties=64
        // +optional
        MySQLConfig map[string]string `json:"mysqlConfig,omitempty"`

        // DeletionPolicy: Retain (default) keeps PVCs and Secret on delete.
        // +kubebuilder:default=Retain
        // +optional
        DeletionPolicy DeletionPolicy `json:"deletionPolicy,omitempty"`

        // Primary optionally names the pod that should be primary (e.g. "shop-1").
        // Changing it triggers a switchover. Empty means "keep the current primary".
        // +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?-[0-9]+$`
        // +optional
        Primary string `json:"primary,omitempty"`
}

// MySQLClusterStatus is the observed state, always derived from live MySQL.
type MySQLClusterStatus struct {
        // ObservedGeneration is the spec generation this status reflects.
        // +optional
        ObservedGeneration int64 `json:"observedGeneration,omitempty"`

        // ReadyReplicas counts members that pass their role's readiness check.
        // +optional
        ReadyReplicas int32 `json:"readyReplicas,omitempty"`

        // Primary is the pod currently acting as writable primary.
        // +optional
        Primary string `json:"primary,omitempty"`

        // +listType=map
        // +listMapKey=type
        // +optional
        Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:subresource:scale:specpath=.spec.replicas,statuspath=.status.readyReplicas
// +kubebuilder:resource:shortName=mysqlc
// +kubebuilder:printcolumn:name="Primary",type=string,JSONPath=`.status.primary`
// +kubebuilder:printcolumn:name="Ready",type=integer,JSONPath=`.status.readyReplicas`
// +kubebuilder:printcolumn:name="Desired",type=integer,JSONPath=`.spec.replicas`
// +kubebuilder:printcolumn:name="Status",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].reason`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 45",message="name must be at most 45 characters (derived object names must fit 63)"
// +kubebuilder:validation:XValidation:rule="!has(self.spec.primary) || self.spec.primary == '' || (self.spec.primary.startsWith(self.metadata.name + '-') && int(self.spec.primary.substring(size(self.metadata.name) + 1)) < self.spec.replicas)",message="spec.primary must be <name>-<ordinal> with ordinal < replicas"

// MySQLCluster is the Schema for the mysqlclusters API.
type MySQLCluster struct {
        metav1.TypeMeta `json:",inline"`
        // +optional
        metav1.ObjectMeta `json:"metadata,omitzero"`

        // +required
        Spec MySQLClusterSpec `json:"spec"`

        // +optional
        Status MySQLClusterStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// MySQLClusterList contains a list of MySQLCluster.
type MySQLClusterList struct {
        metav1.TypeMeta `json:",inline"`
        metav1.ListMeta `json:"metadata,omitzero"`
        Items           []MySQLCluster `json:"items"`
}

func init() {
        SchemeBuilder.Register(func(s *runtime.Scheme) error {
                s.AddKnownTypes(SchemeGroupVersion, &MySQLCluster{}, &MySQLClusterList{})
                return nil
        })
}