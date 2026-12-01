package controller

import (
        corev1 "k8s.io/api/core/v1"
        "k8s.io/apimachinery/pkg/util/intstr"

        mysqlv1alpha1 "github.com/njfiSHAYAN/mysql-operator/api/v1alpha1"
)

func mysqlServicePorts() []corev1.ServicePort {
        return []corev1.ServicePort{{
                Name:       "mysql",
                Port:       mysqlPort,
                TargetPort: intstr.FromInt32(mysqlPort),
                Protocol:   corev1.ProtocolTCP,
        }}
}

// mutateHeadlessService gives every pod a stable DNS name. Not-ready pods
// are published because members must reach each other before they are Ready.
func mutateHeadlessService(c *mysqlv1alpha1.MySQLCluster, s *corev1.Service) {
        s.Labels = commonLabels(c)
        s.Spec.ClusterIP = corev1.ClusterIPNone
        s.Spec.PublishNotReadyAddresses = true
        s.Spec.Selector = selectorLabels(c)
        s.Spec.Ports = mysqlServicePorts()
}

// mutateRoleService builds <name>-primary / <name>-replicas. ClusterIP is
// left alone: the API server assigns it once and it is immutable.
func mutateRoleService(c *mysqlv1alpha1.MySQLCluster, s *corev1.Service, role string) {
        s.Labels = commonLabels(c)
        sel := selectorLabels(c)
        sel[LabelRole] = role
        s.Spec.Selector = sel
        s.Spec.Ports = mysqlServicePorts()
}