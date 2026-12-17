package multidatabase

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	mongodbv1alpha1 "github.com/jordanp/mongodb-operator/api/v1alpha1"
	"github.com/jordanp/mongodb-operator/test/e2e/framework"
)

const ackAnnotationPrefix = "mongodb.example.com/ack-"

var _ = E2EDescribe("one migration fanning out across databases sharing a collection name", func() {
	var (
		k   *framework.KubeHelper
		ctx context.Context
		ns  string
		dbA, dbB, dbC string
	)

	ginkgo.BeforeEach(func() {
		var err error
		k, err = framework.NewKubeHelper()
		Expect(err).NotTo(HaveOccurred())

		ctx = context.Background()
		ns, err = k.CreateNamespace(ctx, "multi-database")
		Expect(err).NotTo(HaveOccurred())
		suffix := strings.TrimPrefix(ns, "multi-database-")

		// Mixed case deliberately: real tenant naming conventions often
		// are, and this exercises the operator's lowercase object-name
		// sanitization (runNameFor/sanitizeForK8sName) live, not just in
		// its unit test.
		dbA = "customerA-db-" + suffix
		dbB = "customerB-db-" + suffix
		dbC = "customerC-db-" + suffix
		for _, db := range []string{dbA, dbB, dbC} {
			Expect(k.SeedDatabase(ctx, db, "orders")).To(Succeed())
		}
	})

	ginkgo.AfterEach(func() {
		Expect(k.DeleteNamespace(ctx, ns)).To(Succeed())
	})

	ginkgo.It("fans one migration out into three independent, concurrently-progressing runs", func() {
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

		suffix := strings.TrimPrefix(ns, "multi-database-")
		target := &mongodbv1alpha1.MongoDBTarget{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "customer-targets",
				Namespace: ns,
				Labels:    map[string]string{"migration-group": "customers"},
			},
			Spec: mongodbv1alpha1.MongoDBTargetSpec{
				ConnectionRef:    corev1.LocalObjectReference{Name: "primary-cluster"},
				DatabaseSelector: mongodbv1alpha1.DatabaseSelector{NamePattern: "^customer.*-" + suffix + "$"},
			},
		}
		Expect(k.Client.Create(ctx, target)).To(Succeed())
		for _, db := range []string{dbA, dbB, dbC} {
			Expect(k.WaitForMatchedDatabasePhase(ctx, ns, "customer-targets", db, "Idle")).To(Succeed())
		}

		// One shared Pod standing in for a workload serving all three
		// tenant databases from the same process. Acks are driven manually
		// (staggered, not simultaneous) rather than via a real self-pausing
		// backend, since the point here is observing three concurrent
		// runs, not re-proving the auto-pause mechanic that the
		// ordered-migrations scenario already covers.
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "customers-backend",
				Namespace: ns,
				Labels:    map[string]string{"app": "customers-backend"},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:    "app",
					Image:   "busybox:stable",
					Command: []string{"sleep", "3600"},
				}},
			},
		}
		Expect(k.Client.Create(ctx, pod)).To(Succeed())

		binding := &mongodbv1alpha1.MongoDBWorkloadBinding{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "customers-backend-binding",
				Namespace: ns,
				Labels:    map[string]string{"bind-group": "customers"},
			},
			Spec: mongodbv1alpha1.MongoDBWorkloadBindingSpec{
				TargetRefs:        []mongodbv1alpha1.BindingTargetRef{{Name: "customer-targets"}},
				WorkloadSelector:  metav1.LabelSelector{MatchLabels: map[string]string{"app": "customers-backend"}},
				AckTimeoutSeconds: 60,
			},
		}
		Expect(k.Client.Create(ctx, binding)).To(Succeed())
		Expect(k.WaitForPodReady(ctx, ns, "customers-backend")).To(Succeed())

		migration := &mongodbv1alpha1.SchemaMigration{
			ObjectMeta: metav1.ObjectMeta{Name: "customers-v1", Namespace: ns},
			Spec: mongodbv1alpha1.SchemaMigrationSpec{
				TargetSelector: metav1.LabelSelector{MatchLabels: map[string]string{"migration-group": "customers"}},
				Collections:    []string{"orders"},
				Version:        1,
				Image:          framework.FakeMigrateImage,
				Steps: mongodbv1alpha1.MigrationSteps{
					Up:   mongodbv1alpha1.MigrationStep{Args: []string{"add-index-on-customer-id"}},
					Down: mongodbv1alpha1.MigrationStep{Args: []string{"drop-index-on-customer-id"}},
				},
				BackoffLimit:          1,
				ActiveDeadlineSeconds: 120,
				RollbackPolicy:        mongodbv1alpha1.RollbackPolicyAutomatic,
				Quiesce: mongodbv1alpha1.QuiesceSpec{
					Required:          true,
					AckTimeoutSeconds: 60,
					BindingSelector:   &metav1.LabelSelector{MatchLabels: map[string]string{"bind-group": "customers"}},
				},
			},
		}
		Expect(k.Client.Create(ctx, migration)).To(Succeed())

		_, err := k.WaitForNRuns(ctx, ns, "customers-v1", 3)
		Expect(err).NotTo(HaveOccurred())

		// Stagger the acks - B, then A, then C - specifically so the three
		// runs visibly interleave instead of lock-stepping.
		for _, db := range []string{dbB, dbA, dbC} {
			Expect(k.WaitForBindingReadonlyState(ctx, ns, "customers-backend-binding", db, "SignalSent")).To(Succeed())
			Expect(k.PatchPodAnnotation(ctx, ns, "customers-backend", ackAnnotationPrefix+db, "true")).To(Succeed())
			time.Sleep(3 * time.Second)
		}

		for _, db := range []string{dbA, dbB, dbC} {
			runName := "customers-v1-customer-targets-" + strings.ToLower(db)
			Expect(k.WaitForRunPhase(ctx, ns, runName, "Succeeded")).To(Succeed())
			Expect(k.WaitForBindingReadonlyState(ctx, ns, "customers-backend-binding", db, "ClearSignalSent")).To(Succeed())
			Expect(k.PatchPodAnnotation(ctx, ns, "customers-backend", ackAnnotationPrefix+db, "false")).To(Succeed())
		}

		for _, db := range []string{dbA, dbB, dbC} {
			Expect(k.WaitForAppliedVersion(ctx, ns, "customer-targets", db, 1)).To(Succeed())
		}

		printEventTrail(ctx, k, ns)
	})
})

// printEventTrail dumps this test's namespace's events, sorted
// chronologically, to the Ginkgo report - this is the human-readable audit
// trail the operator's Event-emitting controllers exist to provide.
func printEventTrail(ctx context.Context, k *framework.KubeHelper, namespace string) {
	var events corev1.EventList
	if err := k.Client.List(ctx, &events, client.InNamespace(namespace)); err != nil {
		ginkgo.GinkgoWriter.Printf("could not list events: %v\n", err)
		return
	}
	sort.Slice(events.Items, func(i, j int) bool {
		return events.Items[i].LastTimestamp.Before(&events.Items[j].LastTimestamp)
	})
	ginkgo.GinkgoWriter.Printf("\n--- audit trail for namespace %s ---\n", namespace)
	for _, e := range events.Items {
		ginkgo.GinkgoWriter.Printf("%s  %-20s %-55s %-18s %s\n",
			e.LastTimestamp.Format(time.RFC3339), e.InvolvedObject.Kind, e.InvolvedObject.Name, e.Reason, e.Message)
	}
	fmt.Fprintln(ginkgo.GinkgoWriter)
}
