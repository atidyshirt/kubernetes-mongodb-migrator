package orderedmigrations

import (
	"context"
	"fmt"
	"strings"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	mongodbv1alpha1 "github.com/jordanp/mongodb-operator/api/v1alpha1"
	"github.com/jordanp/mongodb-operator/test/e2e/framework"
)

const ackAnnotationPrefix = "mongodb.example.com/ack-"

var _ = E2EDescribe("ordered migrations against one real database", func() {
	var (
		k   *framework.KubeHelper
		ctx context.Context
		ns  string
		db  string
	)

	ginkgo.BeforeEach(func() {
		var err error
		k, err = framework.NewKubeHelper()
		Expect(err).NotTo(HaveOccurred())

		ctx = context.Background()
		ns, err = k.CreateNamespace(ctx, "ordered-migrations")
		Expect(err).NotTo(HaveOccurred())
		db = "orders-db-" + strings.TrimPrefix(ns, "ordered-migrations-")

		Expect(k.SeedDatabase(ctx, db, "orders")).To(Succeed())
	})

	ginkgo.AfterEach(func() {
		Expect(k.DeleteNamespace(ctx, ns)).To(Succeed())
	})

	ginkgo.It("applies three ordered migrations, pausing and resuming a real backend Pod each time", func() {
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "mongo-creds", Namespace: ns},
			StringData: map[string]string{"uri": framework.MongoURI},
		}
		Expect(k.Client.Create(ctx, secret)).To(Succeed())

		connection := &mongodbv1alpha1.MongoDBConnection{
			ObjectMeta: metav1.ObjectMeta{Name: "primary-cluster", Namespace: ns},
			Spec: mongodbv1alpha1.MongoDBConnectionSpec{
				ConnectionSecretRef: mongodbv1alpha1.SecretKeyRef{Name: "mongo-creds"},
			},
		}
		Expect(k.Client.Create(ctx, connection)).To(Succeed())

		target := &mongodbv1alpha1.MongoDBTarget{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "orders-target",
				Namespace: ns,
				Labels:    map[string]string{"migration-group": "orders"},
			},
			Spec: mongodbv1alpha1.MongoDBTargetSpec{
				ConnectionRef:    corev1.LocalObjectReference{Name: "primary-cluster"},
				DatabaseSelector: mongodbv1alpha1.DatabaseSelector{Names: []string{db}},
			},
		}
		Expect(k.Client.Create(ctx, target)).To(Succeed())
		Expect(k.WaitForMatchedDatabasePhase(ctx, ns, "orders-target", db, "Idle")).To(Succeed())

		// A real backend: it genuinely writes heartbeats to Mongo, and
		// genuinely pauses itself by reading the Downward-API-projected
		// annotation file - no simulation on the read side, only the ack
		// (below) is driven by the test rather than a self-acking app.
		backendScript := fmt.Sprintf(`#!/bin/sh
i=0
while true; do
  i=$((i+1))
  if grep -q %q /etc/podinfo/readonly-targets 2>/dev/null; then
    echo "[orders-backend] paused - skipping write #$i"
  else
    mongosh "$MONGO_URI" --quiet --eval "db.getSiblingDB('%s').heartbeats.insertOne({n: $i, ts: new Date()})" >/dev/null 2>&1 \
      && echo "[orders-backend] wrote heartbeat #$i" \
      || echo "[orders-backend] write #$i failed"
  fi
  sleep 2
done
`, db, db)

		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: "orders-backend-script", Namespace: ns},
			Data:       map[string]string{"backend.sh": backendScript},
		}
		Expect(k.Client.Create(ctx, configMap)).To(Succeed())

		defaultMode := int32(0755)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "orders-backend",
				Namespace: ns,
				Labels:    map[string]string{"app": "orders-backend"},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:    "app",
					Image:   "mongo:7",
					Command: []string{"/bin/sh", "/scripts/backend.sh"},
					Env: []corev1.EnvVar{{
						Name: "MONGO_URI",
						ValueFrom: &corev1.EnvVarSource{
							SecretKeyRef: &corev1.SecretKeySelector{
								LocalObjectReference: corev1.LocalObjectReference{Name: "mongo-creds"},
								Key:                  "uri",
							},
						},
					}},
					VolumeMounts: []corev1.VolumeMount{
						{Name: "podinfo", MountPath: "/etc/podinfo"},
						{Name: "script", MountPath: "/scripts"},
					},
				}},
				Volumes: []corev1.Volume{
					{
						Name: "podinfo",
						VolumeSource: corev1.VolumeSource{
							DownwardAPI: &corev1.DownwardAPIVolumeSource{
								Items: []corev1.DownwardAPIVolumeFile{{
									Path: "readonly-targets",
									FieldRef: &corev1.ObjectFieldSelector{
										FieldPath: "metadata.annotations['mongodb.example.com/readonly-targets']",
									},
								}},
							},
						},
					},
					{
						Name: "script",
						VolumeSource: corev1.VolumeSource{
							ConfigMap: &corev1.ConfigMapVolumeSource{
								LocalObjectReference: corev1.LocalObjectReference{Name: "orders-backend-script"},
								DefaultMode:          &defaultMode,
							},
						},
					},
				},
			},
		}
		Expect(k.Client.Create(ctx, pod)).To(Succeed())

		binding := &mongodbv1alpha1.MongoDBWorkloadBinding{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "orders-backend-binding",
				Namespace: ns,
				Labels:    map[string]string{"bind-group": "orders"},
			},
			Spec: mongodbv1alpha1.MongoDBWorkloadBindingSpec{
				TargetRefs:        []mongodbv1alpha1.BindingTargetRef{{Name: "orders-target"}},
				WorkloadSelector:  metav1.LabelSelector{MatchLabels: map[string]string{"app": "orders-backend"}},
				SignalChannel:     mongodbv1alpha1.SignalChannelDownwardAPI,
				AckTimeoutSeconds: 60,
			},
		}
		Expect(k.Client.Create(ctx, binding)).To(Succeed())
		Expect(k.WaitForPodReady(ctx, ns, "orders-backend")).To(Succeed())

		for version := int64(1); version <= 3; version++ {
			migrationName := fmt.Sprintf("orders-v%d", version)
			migration := &mongodbv1alpha1.SchemaMigration{
				ObjectMeta: metav1.ObjectMeta{Name: migrationName, Namespace: ns},
				Spec: mongodbv1alpha1.SchemaMigrationSpec{
					TargetSelector: metav1.LabelSelector{MatchLabels: map[string]string{"migration-group": "orders"}},
					Collections:    []string{"orders"},
					Version:        version,
					Image:          framework.FakeMigrateImage,
					Steps: mongodbv1alpha1.MigrationSteps{
						Up:   mongodbv1alpha1.MigrationStep{Args: []string{fmt.Sprintf("step-%d-up", version)}},
						Down: mongodbv1alpha1.MigrationStep{Args: []string{fmt.Sprintf("step-%d-down", version)}},
					},
					BackoffLimit:          1,
					ActiveDeadlineSeconds: 120,
					RollbackPolicy:        mongodbv1alpha1.RollbackPolicyAutomatic,
					Quiesce: mongodbv1alpha1.QuiesceSpec{
						Required:          true,
						AckTimeoutSeconds: 60,
						BindingSelector:   &metav1.LabelSelector{MatchLabels: map[string]string{"bind-group": "orders"}},
					},
				},
			}
			Expect(k.Client.Create(ctx, migration)).To(Succeed())

			run, err := k.WaitForSingleRun(ctx, ns, migrationName)
			Expect(err).NotTo(HaveOccurred())
			jobName := run.Name + "-up"

			Expect(k.WaitForBindingReadonlyState(ctx, ns, "orders-backend-binding", db, "SignalSent")).To(Succeed())
			Expect(k.PatchPodAnnotation(ctx, ns, "orders-backend", ackAnnotationPrefix+db, "true")).To(Succeed())
			Expect(k.WaitForBindingReadonlyState(ctx, ns, "orders-backend-binding", db, "Acked")).To(Succeed())

			Expect(k.WaitForJobComplete(ctx, ns, jobName)).To(Succeed())

			// Wait for the clear request before acking false - acking too
			// early races the binding's "a previously-acked Pod looks
			// unacked again" re-signal logic (meant for a new replica
			// joining mid-signal).
			Expect(k.WaitForBindingReadonlyState(ctx, ns, "orders-backend-binding", db, "ClearSignalSent")).To(Succeed())
			Expect(k.PatchPodAnnotation(ctx, ns, "orders-backend", ackAnnotationPrefix+db, "false")).To(Succeed())

			Expect(k.WaitForAppliedVersion(ctx, ns, "orders-target", db, version)).To(Succeed())
			Expect(k.WaitForRunPhase(ctx, ns, run.Name, "ReadyToResume")).To(Succeed())
		}
	})
})
