package controller

import (
        "crypto/sha256"
        "encoding/hex"
        "encoding/json"

        appsv1 "k8s.io/api/apps/v1"
        corev1 "k8s.io/api/core/v1"
        metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
        "k8s.io/utils/ptr"

        mysqlv1alpha1 "github.com/njfiSHAYAN/mysql-operator/api/v1alpha1"
)

const (
        // AnnotationTemplateHash stores the hash of the pod template the operator
        // last wrote, so API-server defaulting never causes a diff.
        AnnotationTemplateHash = "mysql.homework.dev/template-hash"

        mysqlUID = 999 // uid/gid of user "mysql" in the official image
)

func mysqlImage(c *mysqlv1alpha1.MySQLCluster) string { return "mysql:" + c.Spec.Version }

func hashObject(o any) (string, error) {
        b, err := json.Marshal(o) // map keys are sorted -> deterministic
        if err != nil {
                return "", err
        }
        sum := sha256.Sum256(b)
        return hex.EncodeToString(sum[:])[:16], nil
}

func buildVolumeClaimTemplate(c *mysqlv1alpha1.MySQLCluster) corev1.PersistentVolumeClaim {
        return corev1.PersistentVolumeClaim{
                // Labels are copied to every PVC, so the operator can find them for resize.
                ObjectMeta: metav1.ObjectMeta{Name: "data", Labels: selectorLabels(c)},
                Spec: corev1.PersistentVolumeClaimSpec{
                        AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
                        StorageClassName: c.Spec.Storage.StorageClassName,
                        Resources: corev1.VolumeResourceRequirements{
                                Requests: corev1.ResourceList{corev1.ResourceStorage: c.Spec.Storage.Size},
                        },
                },
        }
}

func buildPodTemplate(c *mysqlv1alpha1.MySQLCluster, cfgHash string) corev1.PodTemplateSpec {
        image := mysqlImage(c)
        ping := []string{"mysqladmin", "ping", "--protocol=TCP", "-h127.0.0.1", "--connect-timeout=3"}

        return corev1.PodTemplateSpec{
                ObjectMeta: metav1.ObjectMeta{
                        Labels:      commonLabels(c),
                        Annotations: map[string]string{AnnotationConfigHash: cfgHash},
                },
                Spec: corev1.PodSpec{
                        TerminationGracePeriodSeconds: ptr.To[int64](60),
                        SecurityContext: &corev1.PodSecurityContext{
                                FSGroup:             ptr.To[int64](mysqlUID),
                                FSGroupChangePolicy: ptr.To(corev1.FSGroupChangeOnRootMismatch),
                        },
                        Affinity: &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
                                PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{
                                        Weight: 100,
                                        PodAffinityTerm: corev1.PodAffinityTerm{
                                                TopologyKey:   "kubernetes.io/hostname",
                                                LabelSelector: &metav1.LabelSelector{MatchLabels: selectorLabels(c)},
                                        },
                                }},
                        }},
                        InitContainers: []corev1.Container{{
                                Name:    "init-config",
                                Image:   image,
                                Command: []string{"/bin/bash", "/mnt/config/init.sh"},
                                Env: []corev1.EnvVar{
                                        {Name: "HEADLESS_SERVICE", Value: headlessServiceName(c)},
                                        {Name: "POD_NAMESPACE", ValueFrom: &corev1.EnvVarSource{
                                                FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"},
                                        }},
                                },
                                VolumeMounts: []corev1.VolumeMount{
                                        {Name: "config", MountPath: "/mnt/config", ReadOnly: true},
                                        {Name: "conf", MountPath: "/etc/mysql/conf.d"},
                                },
                        }},
                        Containers: []corev1.Container{{
                                Name:  "mysql",
                                Image: image,
                                Ports: []corev1.ContainerPort{{Name: "mysql", ContainerPort: mysqlPort}},
                                Env: []corev1.EnvVar{
                                        {Name: "MYSQL_ROOT_PASSWORD_FILE", Value: "/etc/mysql-secrets/root-password"},
                                        {Name: "LAG_MAX", Value: "30"},
                                },
                                Resources: *c.Spec.Resources.DeepCopy(),
                                VolumeMounts: []corev1.VolumeMount{
                                        {Name: "data", MountPath: "/var/lib/mysql"},
                                        {Name: "conf", MountPath: "/etc/mysql/conf.d"},
                                        {Name: "config", MountPath: "/mnt/config", ReadOnly: true},
                                        {Name: "secrets", MountPath: "/etc/mysql-secrets", ReadOnly: true},
                                },
                                StartupProbe: &corev1.Probe{
                                        ProbeHandler:     corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: ping}},
                                        PeriodSeconds:    10,
                                        TimeoutSeconds:   5,
                                        FailureThreshold: 60,
                                },
                                LivenessProbe: &corev1.Probe{
                                        ProbeHandler:     corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: ping}},
                                        PeriodSeconds:    10,
                                        TimeoutSeconds:   5,
                                        FailureThreshold: 6,
                                },
                                ReadinessProbe: &corev1.Probe{
                                        ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{
                                                Command: []string{"/bin/bash", "/mnt/config/readiness.sh"},
                                        }},
                                        PeriodSeconds:    5,
                                        TimeoutSeconds:   5,
                                        FailureThreshold: 2,
                                },
                        }},
                        Volumes: []corev1.Volume{
                                {Name: "conf", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
                                {Name: "config", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
                                        LocalObjectReference: corev1.LocalObjectReference{Name: configMapName(c)},
                                        DefaultMode:          ptr.To[int32](0o755),
                                }}},
                                {Name: "secrets", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
                                        DefaultMode: ptr.To[int32](0o440),
                                        Sources: []corev1.VolumeProjection{
                                                {Secret: &corev1.SecretProjection{
                                                        LocalObjectReference: corev1.LocalObjectReference{Name: rootPasswordSecretName(c)},
                                                        Items:                []corev1.KeyToPath{{Key: KeyRootPassword, Path: "root-password"}},
                                                }},
                                                {Secret: &corev1.SecretProjection{
                                                        LocalObjectReference: corev1.LocalObjectReference{Name: credentialsSecretName(c)},
                                                        Items:                []corev1.KeyToPath{{Key: KeyHealthcheckPassword, Path: "healthcheck-password"}},
                                                }},
                                        },
                                }}},
                        },
                },
        }
}

func mutateStatefulSet(c *mysqlv1alpha1.MySQLCluster, sts *appsv1.StatefulSet, cfgHash string) error {
        sts.Labels = commonLabels(c)

        // Immutable after creation: set only when the object is new.
        if sts.CreationTimestamp.IsZero() {
                sts.Spec.ServiceName = headlessServiceName(c)
                sts.Spec.Selector = &metav1.LabelSelector{MatchLabels: selectorLabels(c)}
                sts.Spec.PodManagementPolicy = appsv1.ParallelPodManagement
                sts.Spec.VolumeClaimTemplates = []corev1.PersistentVolumeClaim{buildVolumeClaimTemplate(c)}
        }

        sts.Spec.Replicas = ptr.To(c.Spec.Replicas)
        sts.Spec.UpdateStrategy = appsv1.StatefulSetUpdateStrategy{
                Type: appsv1.OnDeleteStatefulSetStrategyType,
        }

        whenDeleted := appsv1.RetainPersistentVolumeClaimRetentionPolicyType
        if c.Spec.DeletionPolicy == mysqlv1alpha1.DeletionPolicyDelete {
                whenDeleted = appsv1.DeletePersistentVolumeClaimRetentionPolicyType
        }
        sts.Spec.PersistentVolumeClaimRetentionPolicy = &appsv1.StatefulSetPersistentVolumeClaimRetentionPolicy{
                WhenDeleted: whenDeleted,
                WhenScaled:  appsv1.RetainPersistentVolumeClaimRetentionPolicyType,
        }

        tmpl := buildPodTemplate(c, cfgHash)
        h, err := hashObject(tmpl)
        if err != nil {
                return err
        }
        if sts.Annotations == nil {
                sts.Annotations = map[string]string{}
        }
        if sts.Annotations[AnnotationTemplateHash] != h {
                sts.Spec.Template = tmpl
                sts.Annotations[AnnotationTemplateHash] = h
        }
        return nil
}