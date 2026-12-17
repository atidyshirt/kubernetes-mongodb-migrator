package controller

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"

	mongodbv1alpha1 "github.com/jordanp/mongodb-operator/api/v1alpha1"
)

var nameCounter int64

// uniqueName avoids collisions between test runs sharing one envtest instance.
func uniqueName(prefix string) string {
	n := atomic.AddInt64(&nameCounter, 1)
	return fmt.Sprintf("%s-%d", prefix, n)
}

// createTenantDatabase creates a real database in the testcontainers Mongo,
// with one real collection per name in collections. Mongo only materializes
// a database once something is written to it, so each collection gets one
// seed document - this is what makes the database "real" enough for a future
// discovery controller's listDatabases/listCollections to actually find it.
func createTenantDatabase(t *testing.T, ctx context.Context, dbName string, collections ...string) {
	t.Helper()
	db := mongoClient.Database(dbName)
	for _, coll := range collections {
		if _, err := db.Collection(coll).InsertOne(ctx, map[string]any{"seed": true}); err != nil {
			t.Fatalf("seed collection %s.%s: %v", dbName, coll, err)
		}
	}
}

// dropTenantDatabase removes a database created by createTenantDatabase.
// The Mongo container is shared across every test in this package (started
// once in TestMain), so tests that create real databases must clean up
// after themselves or leave leftovers that a later test's selector could
// accidentally match.
func dropTenantDatabase(t *testing.T, ctx context.Context, dbName string) {
	t.Helper()
	if err := mongoClient.Database(dbName).Drop(ctx); err != nil {
		t.Errorf("drop database %s: %v", dbName, err)
	}
}

// newConnectionWithSecret creates a MongoDBConnection in Kubernetes, backed
// by a Secret holding the real testcontainers Mongo URI - this is "here's my
// Mongo cluster" made real for the test.
func newConnectionWithSecret(t *testing.T, ctx context.Context, name, ns string) *mongodbv1alpha1.MongoDBConnection {
	t.Helper()
	secretName := name + "-creds"
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: secretName, Namespace: ns},
		StringData: map[string]string{"uri": mongoURI},
	}
	if err := k8sClient.Create(ctx, secret); err != nil {
		t.Fatalf("create connection secret: %v", err)
	}
	conn := &mongodbv1alpha1.MongoDBConnection{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: mongodbv1alpha1.MongoDBConnectionSpec{
			ConnectionSecretRef: mongodbv1alpha1.SecretKeyRef{Name: secretName},
		},
	}
	if err := k8sClient.Create(ctx, conn); err != nil {
		t.Fatalf("create connection: %v", err)
	}
	return conn
}

func newTarget(name, ns, connectionName string, selector mongodbv1alpha1.DatabaseSelector, labels map[string]string) *mongodbv1alpha1.MongoDBTarget {
	return &mongodbv1alpha1.MongoDBTarget{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: labels},
		Spec: mongodbv1alpha1.MongoDBTargetSpec{
			ConnectionRef:    corev1.LocalObjectReference{Name: connectionName},
			DatabaseSelector: selector,
		},
	}
}

func newMigration(name, ns string, targetSelector map[string]string, collections []string, version int64, rollback mongodbv1alpha1.RollbackPolicy) *mongodbv1alpha1.SchemaMigration {
	return &mongodbv1alpha1.SchemaMigration{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: mongodbv1alpha1.SchemaMigrationSpec{
			TargetSelector: metav1.LabelSelector{MatchLabels: targetSelector},
			Collections:    collections,
			Version:        version,
			Image:          "example.com/migrate:v1",
			Steps: mongodbv1alpha1.MigrationSteps{
				Up:   mongodbv1alpha1.MigrationStep{Args: []string{"up"}},
				Down: mongodbv1alpha1.MigrationStep{Args: []string{"down"}},
			},
			RollbackPolicy: rollback,
			Quiesce:        mongodbv1alpha1.QuiesceSpec{Required: false},
		},
	}
}

// seedMatchedDatabase directly patches a MongoDBTarget's status as if a
// discovery pass had already found dbName. Used by tests that want to
// validate the state machine (lock/quiesce/job/rollback) independently of
// discovery timing. The real MongoDBTargetReconciler is live in this suite
// and may be writing this target's status concurrently (its own discovery
// pass against the target's connection), so this retries on conflict like
// any other writer of this object.
func seedMatchedDatabase(t *testing.T, ctx context.Context, targetName, ns, dbName string) {
	t.Helper()
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var target mongodbv1alpha1.MongoDBTarget
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: targetName}, &target); err != nil {
			return err
		}
		if target.Status.MatchedDatabases == nil {
			target.Status.MatchedDatabases = map[string]mongodbv1alpha1.MatchedDatabaseStatus{}
		}
		target.Status.MatchedDatabases[dbName] = mongodbv1alpha1.MatchedDatabaseStatus{Phase: mongodbv1alpha1.MongoDBTargetPhaseIdle}
		return k8sClient.Status().Update(ctx, &target)
	})
	if err != nil {
		t.Fatalf("seed matched database %s on target %s: %v", dbName, targetName, err)
	}
}

// markJobSucceeded simulates what a real Job controller + kubelet would
// report once a migration Job's pod exits 0: envtest runs no such controller.
func markJobSucceeded(t *testing.T, ctx context.Context, ns, name string) {
	t.Helper()
	var job batchv1.Job
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &job); err != nil {
		t.Fatalf("get job %s: %v", name, err)
	}
	now := metav1.Now()
	job.Status.Succeeded = 1
	job.Status.StartTime = &now
	job.Status.CompletionTime = &now
	// Recent Kubernetes versions require SuccessCriteriaMet before Complete can
	// be set - this is what a real Job controller does internally; here we do
	// it by hand since envtest runs no such controller.
	job.Status.Conditions = append(job.Status.Conditions,
		batchv1.JobCondition{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue, LastTransitionTime: now},
		batchv1.JobCondition{Type: batchv1.JobComplete, Status: corev1.ConditionTrue, LastTransitionTime: now},
	)
	if err := k8sClient.Status().Update(ctx, &job); err != nil {
		t.Fatalf("mark job %s succeeded: %v", name, err)
	}
}

// markJobFailed simulates a Job that exhausted its backoffLimit.
func markJobFailed(t *testing.T, ctx context.Context, ns, name string) {
	t.Helper()
	var job batchv1.Job
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &job); err != nil {
		t.Fatalf("get job %s: %v", name, err)
	}
	now := metav1.Now()
	job.Status.Failed = 1
	job.Status.StartTime = &now
	job.Status.Conditions = append(job.Status.Conditions,
		batchv1.JobCondition{Type: batchv1.JobFailureTarget, Status: corev1.ConditionTrue, LastTransitionTime: now},
		batchv1.JobCondition{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, LastTransitionTime: now},
	)
	if err := k8sClient.Status().Update(ctx, &job); err != nil {
		t.Fatalf("mark job %s failed: %v", name, err)
	}
}

// ackPod simulates the app's side of the handshake: toggling its own ack
// annotation for one database, true once quiesced, false once resumed.
func ackPod(t *testing.T, ctx context.Context, podName, ns, dbName string, ack bool) {
	t.Helper()
	var pod corev1.Pod
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: podName}, &pod); err != nil {
		t.Fatalf("get pod %s: %v", podName, err)
	}
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations[ackAnnotationPrefix+dbName] = fmt.Sprintf("%t", ack)
	if err := k8sClient.Update(ctx, &pod); err != nil {
		t.Fatalf("ack pod %s: %v", podName, err)
	}
}

// requestBindingSignal simulates the run controller's request step without
// requiring a real SchemaMigrationRun, for binding-controller-only tests.
// The binding controller is live and reconciling the same object concurrently,
// so this retries on write conflicts exactly like production code does.
func requestBindingSignal(t *testing.T, ctx context.Context, name, ns, dbName string) {
	t.Helper()
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var binding mongodbv1alpha1.MongoDBWorkloadBinding
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &binding); err != nil {
			return err
		}
		if binding.Status.PerDatabase == nil {
			binding.Status.PerDatabase = map[string]mongodbv1alpha1.PerDatabaseStatus{}
		}
		binding.Status.PerDatabase[dbName] = mongodbv1alpha1.PerDatabaseStatus{ReadonlyState: mongodbv1alpha1.ReadonlyStateSignalSent}
		return k8sClient.Status().Update(ctx, &binding)
	})
	if err != nil {
		t.Fatalf("request signal on binding %s: %v", name, err)
	}
}

// requestBindingClear simulates the run controller's clear step.
func requestBindingClear(t *testing.T, ctx context.Context, name, ns, dbName string) {
	t.Helper()
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var binding mongodbv1alpha1.MongoDBWorkloadBinding
		if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &binding); err != nil {
			return err
		}
		if binding.Status.PerDatabase == nil {
			binding.Status.PerDatabase = map[string]mongodbv1alpha1.PerDatabaseStatus{}
		}
		status := binding.Status.PerDatabase[dbName]
		status.ReadonlyState = mongodbv1alpha1.ReadonlyStateClearSignalSent
		binding.Status.PerDatabase[dbName] = status
		return k8sClient.Status().Update(ctx, &binding)
	})
	if err != nil {
		t.Fatalf("request clear on binding %s: %v", name, err)
	}
}
