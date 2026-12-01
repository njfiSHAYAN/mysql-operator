package controller

import (
        "crypto/rand"
        "math/big"

        corev1 "k8s.io/api/core/v1"

        mysqlv1alpha1 "github.com/njfiSHAYAN/mysql-operator/api/v1alpha1"
)

// mutateCredentialsSecret fills in missing passwords and never changes an
// existing one: regenerating on every reconcile would lock the operator
// (and the pods) out of MySQL, and would not be idempotent.
func mutateCredentialsSecret(c *mysqlv1alpha1.MySQLCluster, s *corev1.Secret) error {
        s.Labels = commonLabels(c)
        s.Type = corev1.SecretTypeOpaque
        if s.Data == nil {
                s.Data = map[string][]byte{}
        }
        keys := []string{KeyReplicationPassword, KeyHealthcheckPassword}
        if c.Spec.RootPasswordSecretRef == nil {
                keys = append(keys, KeyRootPassword)
        }
        for _, k := range keys {
                if len(s.Data[k]) > 0 {
                        continue
                }
                p, err := randomPassword(24)
                if err != nil {
                        return err
                }
                s.Data[k] = []byte(p)
        }
        return nil
}

// Alphanumeric only: no quoting problems in SQL, shell or my.cnf.
// 24 chars from 62 symbols is ~143 bits of entropy.
const passwordChars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"

func randomPassword(n int) (string, error) {
        b := make([]byte, n)
        max := big.NewInt(int64(len(passwordChars)))
        for i := range b {
                x, err := rand.Int(rand.Reader, max) // crypto/rand, not math/rand
                if err != nil {
                        return "", err
                }
                b[i] = passwordChars[x.Int64()]
        }
        return string(b), nil
}