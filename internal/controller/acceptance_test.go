package controller

import (
	"context"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	mongodbv1alpha1 "github.com/jordanp/mongodb-operator/api/v1alpha1"
)

// This file is split into two tiers:
//
// Tier 1 ("Discovery*") exercises the new mental model end to end against a
// real MongoDB: create real tenant databases, point a MongoDBTarget selector
// at them, and let MongoDBTargetReconciler discover and act on them with no
// MongoDBTarget status manually seeded.
//
// Tier 2 ("StateMachine*"/"Binding*") bypasses discovery by seeding
// MatchedDatabases directly (seedMatchedDatabase), to exercise the rest of
// the pipeline - locking, quiescing, running the Job, rollback, the binding
// handshake - independently of discovery timing.

// --- Tier 1: true acceptance tests, real discovery required ---

func TestDiscovery_PopulatesMatchedDatabasesFromRealMongo(t *testing.T) {
	ctx := context.Background()
	ns := testNamespace

	connName := uniqueName("conn")
	newConnectionWithSecret(t, ctx, connName, ns)

	// The Mongo container is shared across every test in this package, so
	// the selector must be scoped tightly enough to this test's own tenant
	// prefix that it can never match another test's (uncleaned) leftovers.
	tenantPrefix := uniqueName("tenant")
	dbA := tenantPrefix + "a"
	dbB := tenantPrefix + "b"
	createTenantDatabase(t, ctx, dbA, "orders")
	createTenantDatabase(t, ctx, dbB, "orders")
	t.Cleanup(func() { dropTenantDatabase(t, ctx, dbA) })
	t.Cleanup(func() { dropTenantDatabase(t, ctx, dbB) })

	target := newTarget(uniqueName("target"), ns, connName,
		mongodbv1alpha1.DatabaseSelector{NamePattern: "^" + tenantPrefix}, nil)
	if err := k8sClient.Create(ctx, target); err != nil {
		t.Fatalf("create target: %v", err)
	}

	eventually(t, 10*time.Second, func() (bool, error) {
		var got mongodbv1alpha1.MongoDBTarget
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(target), &got); err != nil {
			return false, err
		}
		_, hasA := got.Status.MatchedDatabases[dbA]
		_, hasB := got.Status.MatchedDatabases[dbB]
		return hasA && hasB, nil
	})
}

func TestDiscovery_SchemaMigrationFansOutAcrossRealDatabases(t *testing.T) {
	ctx := context.Background()
	ns := testNamespace
	group := map[string]string{"migration-group": uniqueName("grp")}

	connName := uniqueName("conn")
	newConnectionWithSecret(t, ctx, connName, ns)

	tenantPrefix := uniqueName("tenant")
	// dbA deliberately has an uppercase letter: real tenant naming
	// conventions (e.g. "customerA-db") commonly do, and a live cluster
	// validation run once caught a bug where the fan-out controller passed
	// a raw database name straight into a Kubernetes object name, which
	// must be lowercase RFC 1123 - see runNameFor/sanitizeForK8sName.
	dbA := tenantPrefix + "A"
	dbB := tenantPrefix + "b"
	createTenantDatabase(t, ctx, dbA, "orders", "inventory")
	createTenantDatabase(t, ctx, dbB, "orders", "inventory")
	t.Cleanup(func() { dropTenantDatabase(t, ctx, dbA) })
	t.Cleanup(func() { dropTenantDatabase(t, ctx, dbB) })

	target := newTarget(uniqueName("target"), ns, connName,
		mongodbv1alpha1.DatabaseSelector{NamePattern: "^" + tenantPrefix}, group)
	if err := k8sClient.Create(ctx, target); err != nil {
		t.Fatalf("create target: %v", err)
	}

	migration := newMigration(uniqueName("migration"), ns, group, []string{"orders"}, 1, mongodbv1alpha1.RollbackPolicyAutomatic)
	if err := k8sClient.Create(ctx, migration); err != nil {
		t.Fatalf("create migration: %v", err)
	}

	// Expect one SchemaMigrationRun per real database discovered under the
	// target, each scoped to the "orders" collection named in the migration -
	// not one run per MongoDBTarget object (there's only one of those here).
	eventually(t, 15*time.Second, func() (bool, error) {
		var runs mongodbv1alpha1.SchemaMigrationRunList
		if err := k8sClient.List(ctx, &runs, client.InNamespace(ns), client.MatchingLabels{LabelSchemaMigration: migration.Name}); err != nil {
			return false, err
		}
		if len(runs.Items) != 2 {
			return false, nil
		}
		seen := map[string]bool{}
		for _, run := range runs.Items {
			seen[run.Spec.DatabaseName] = true
			if len(run.Spec.Collections) != 1 || run.Spec.Collections[0] != "orders" {
				t.Fatalf("run %s has collections %v, want [orders]", run.Name, run.Spec.Collections)
			}
		}
		return seen[dbA] && seen[dbB], nil
	})
}

// --- Tier 2: state machine against seeded (discovery-bypassed) matches ---

func TestStateMachine_LocksSeededDatabaseIndependently(t *testing.T) {
	ctx := context.Background()
	ns := testNamespace
	group := map[string]string{"migration-group": uniqueName("grp")}

	connName := uniqueName("conn")
	newConnectionWithSecret(t, ctx, connName, ns)

	target := newTarget(uniqueName("target"), ns, connName, mongodbv1alpha1.DatabaseSelector{}, group)
	if err := k8sClient.Create(ctx, target); err != nil {
		t.Fatalf("create target: %v", err)
	}
	dbName := uniqueName("customera")
	seedMatchedDatabase(t, ctx, target.Name, ns, dbName)

	migration := newMigration(uniqueName("migration"), ns, group, []string{"orders"}, 1, mongodbv1alpha1.RollbackPolicyAutomatic)
	if err := k8sClient.Create(ctx, migration); err != nil {
		t.Fatalf("create migration: %v", err)
	}

	var run mongodbv1alpha1.SchemaMigrationRun
	eventually(t, 10*time.Second, func() (bool, error) {
		var runs mongodbv1alpha1.SchemaMigrationRunList
		if err := k8sClient.List(ctx, &runs, client.InNamespace(ns), client.MatchingLabels{LabelSchemaMigration: migration.Name}); err != nil {
			return false, err
		}
		if len(runs.Items) != 1 {
			return false, nil
		}
		run = runs.Items[0]
		return run.Spec.DatabaseName == dbName, nil
	})

	eventually(t, 10*time.Second, func() (bool, error) {
		var got mongodbv1alpha1.MongoDBTarget
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(target), &got); err != nil {
			return false, err
		}
		dbStatus := got.Status.MatchedDatabases[dbName]
		return dbStatus.Phase == mongodbv1alpha1.MongoDBTargetPhaseLocked &&
			dbStatus.ActiveRunRef != nil && dbStatus.ActiveRunRef.Name == run.Name, nil
	})

	upJobName := run.Name + "-up"
	eventually(t, 10*time.Second, func() (bool, error) {
		var job batchv1.Job
		return k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: upJobName}, &job) == nil, nil
	})
	markJobSucceeded(t, ctx, ns, upJobName)

	eventually(t, 10*time.Second, func() (bool, error) {
		var got mongodbv1alpha1.MongoDBTarget
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(target), &got); err != nil {
			return false, err
		}
		dbStatus := got.Status.MatchedDatabases[dbName]
		return dbStatus.Phase == mongodbv1alpha1.MongoDBTargetPhaseIdle && dbStatus.AppliedVersion == 1, nil
	})
}

func TestStateMachine_RollbackLeavesOtherDatabaseUntouched(t *testing.T) {
	ctx := context.Background()
	ns := testNamespace
	group := map[string]string{"migration-group": uniqueName("grp")}

	connName := uniqueName("conn")
	newConnectionWithSecret(t, ctx, connName, ns)

	target := newTarget(uniqueName("target"), ns, connName, mongodbv1alpha1.DatabaseSelector{}, group)
	if err := k8sClient.Create(ctx, target); err != nil {
		t.Fatalf("create target: %v", err)
	}
	dbBroken := uniqueName("customerbroken")
	dbHealthy := uniqueName("customerhealthy")
	seedMatchedDatabase(t, ctx, target.Name, ns, dbBroken)
	seedMatchedDatabase(t, ctx, target.Name, ns, dbHealthy)

	migration := newMigration(uniqueName("migration"), ns, group, []string{"orders"}, 1, mongodbv1alpha1.RollbackPolicyAutomatic)
	if err := k8sClient.Create(ctx, migration); err != nil {
		t.Fatalf("create migration: %v", err)
	}

	var runs mongodbv1alpha1.SchemaMigrationRunList
	eventually(t, 10*time.Second, func() (bool, error) {
		if err := k8sClient.List(ctx, &runs, client.InNamespace(ns), client.MatchingLabels{LabelSchemaMigration: migration.Name}); err != nil {
			return false, err
		}
		return len(runs.Items) == 2, nil
	})

	var brokenRun, healthyRun mongodbv1alpha1.SchemaMigrationRun
	for _, run := range runs.Items {
		switch run.Spec.DatabaseName {
		case dbBroken:
			brokenRun = run
		case dbHealthy:
			healthyRun = run
		}
	}

	// Fail the broken database's up Job, succeed the healthy one's.
	brokenUpJob := brokenRun.Name + "-up"
	healthyUpJob := healthyRun.Name + "-up"
	eventually(t, 10*time.Second, func() (bool, error) {
		var j1, j2 batchv1.Job
		return k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: brokenUpJob}, &j1) == nil &&
			k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: healthyUpJob}, &j2) == nil, nil
	})
	markJobFailed(t, ctx, ns, brokenUpJob)
	markJobSucceeded(t, ctx, ns, healthyUpJob)

	brokenDownJob := brokenRun.Name + "-down"
	eventually(t, 10*time.Second, func() (bool, error) {
		var job batchv1.Job
		return k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: brokenDownJob}, &job) == nil, nil
	})
	markJobSucceeded(t, ctx, ns, brokenDownJob)

	eventually(t, 10*time.Second, func() (bool, error) {
		var got mongodbv1alpha1.MongoDBTarget
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(target), &got); err != nil {
			return false, err
		}
		broken := got.Status.MatchedDatabases[dbBroken]
		healthy := got.Status.MatchedDatabases[dbHealthy]
		return broken.Phase == mongodbv1alpha1.MongoDBTargetPhaseIdle && broken.AppliedVersion == 0 &&
			healthy.Phase == mongodbv1alpha1.MongoDBTargetPhaseIdle && healthy.AppliedVersion == 1, nil
	})
}

// --- Tier 2: binding handshake resolves through a target's matched databases ---

func TestBinding_ResolvesHandshakeThroughMatchedDatabases(t *testing.T) {
	ctx := context.Background()
	ns := testNamespace

	connName := uniqueName("conn")
	newConnectionWithSecret(t, ctx, connName, ns)

	target := newTarget(uniqueName("target"), ns, connName, mongodbv1alpha1.DatabaseSelector{}, nil)
	if err := k8sClient.Create(ctx, target); err != nil {
		t.Fatalf("create target: %v", err)
	}
	dbName := uniqueName("customera")
	seedMatchedDatabase(t, ctx, target.Name, ns, dbName)

	podLabel := map[string]string{"app": uniqueName("app")}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: uniqueName("pod"), Namespace: ns, Labels: podLabel},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "busybox"}}},
	}
	if err := k8sClient.Create(ctx, pod); err != nil {
		t.Fatalf("create pod: %v", err)
	}

	binding := &mongodbv1alpha1.MongoDBWorkloadBinding{
		ObjectMeta: metav1.ObjectMeta{Name: uniqueName("binding"), Namespace: ns},
		Spec: mongodbv1alpha1.MongoDBWorkloadBindingSpec{
			TargetRefs:        []mongodbv1alpha1.BindingTargetRef{{Name: target.Name}},
			WorkloadSelector:  metav1.LabelSelector{MatchLabels: podLabel},
			AckTimeoutSeconds: 30,
		},
	}
	if err := k8sClient.Create(ctx, binding); err != nil {
		t.Fatalf("create binding: %v", err)
	}

	// The binding never names dbName itself - it only names the target. It
	// must resolve the real database name by reading the target's status.
	eventually(t, 10*time.Second, func() (bool, error) {
		var got mongodbv1alpha1.MongoDBWorkloadBinding
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(binding), &got); err != nil {
			return false, err
		}
		_, ok := got.Status.PerDatabase[dbName]
		return ok, nil
	})

	requestBindingSignal(t, ctx, binding.Name, ns, dbName)
	ackPod(t, ctx, pod.Name, ns, dbName, true)

	eventually(t, 10*time.Second, func() (bool, error) {
		var got mongodbv1alpha1.MongoDBWorkloadBinding
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(binding), &got); err != nil {
			return false, err
		}
		return got.Status.PerDatabase[dbName].ReadonlyState == mongodbv1alpha1.ReadonlyStateAcked, nil
	})
}

// --- Tier 2: end-to-end two-phase handshake gate, discovery bypassed ---

func TestEndToEnd_TwoPhaseHandshakeGatesMigration(t *testing.T) {
	ctx := context.Background()
	ns := testNamespace
	group := map[string]string{"migration-group": uniqueName("grp")}
	bindGroup := map[string]string{"bind-group": uniqueName("bindgrp")}
	podLabel := map[string]string{"app": uniqueName("app")}

	connName := uniqueName("conn")
	newConnectionWithSecret(t, ctx, connName, ns)

	target := newTarget(uniqueName("target"), ns, connName, mongodbv1alpha1.DatabaseSelector{}, group)
	if err := k8sClient.Create(ctx, target); err != nil {
		t.Fatalf("create target: %v", err)
	}
	dbName := uniqueName("customera")
	seedMatchedDatabase(t, ctx, target.Name, ns, dbName)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: uniqueName("pod"), Namespace: ns, Labels: podLabel},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "busybox"}}},
	}
	if err := k8sClient.Create(ctx, pod); err != nil {
		t.Fatalf("create pod: %v", err)
	}

	binding := &mongodbv1alpha1.MongoDBWorkloadBinding{
		ObjectMeta: metav1.ObjectMeta{Name: uniqueName("binding"), Namespace: ns, Labels: bindGroup},
		Spec: mongodbv1alpha1.MongoDBWorkloadBindingSpec{
			TargetRefs:        []mongodbv1alpha1.BindingTargetRef{{Name: target.Name}},
			WorkloadSelector:  metav1.LabelSelector{MatchLabels: podLabel},
			AckTimeoutSeconds: 30,
		},
	}
	if err := k8sClient.Create(ctx, binding); err != nil {
		t.Fatalf("create binding: %v", err)
	}

	migration := newMigration(uniqueName("migration"), ns, group, []string{"orders"}, 1, mongodbv1alpha1.RollbackPolicyManual)
	migration.Spec.Quiesce.Required = true
	migration.Spec.Quiesce.AckTimeoutSeconds = 30
	migration.Spec.Quiesce.BindingSelector = &metav1.LabelSelector{MatchLabels: bindGroup}
	if err := k8sClient.Create(ctx, migration); err != nil {
		t.Fatalf("create migration: %v", err)
	}

	var run mongodbv1alpha1.SchemaMigrationRun
	eventually(t, 10*time.Second, func() (bool, error) {
		var runs mongodbv1alpha1.SchemaMigrationRunList
		if err := k8sClient.List(ctx, &runs, client.InNamespace(ns), client.MatchingLabels{LabelSchemaMigration: migration.Name}); err != nil {
			return false, err
		}
		if len(runs.Items) != 1 {
			return false, nil
		}
		run = runs.Items[0]
		return len(run.Spec.Quiesce.BindingRefs) == 1, nil
	})

	eventually(t, 10*time.Second, func() (bool, error) {
		var got mongodbv1alpha1.MongoDBWorkloadBinding
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(binding), &got); err != nil {
			return false, err
		}
		return got.Status.PerDatabase[dbName].ReadonlyState == mongodbv1alpha1.ReadonlyStateSignalSent, nil
	})

	// The core guarantee: no Job before the ack, even if we wait a bit.
	time.Sleep(2 * time.Second)
	upJobName := run.Name + "-up"
	var prematureJob batchv1.Job
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: upJobName}, &prematureJob); err == nil {
		t.Fatalf("migration Job %q was created before the workload acknowledged read-only", upJobName)
	}

	ackPod(t, ctx, pod.Name, ns, dbName, true)

	eventually(t, 10*time.Second, func() (bool, error) {
		var job batchv1.Job
		return k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: upJobName}, &job) == nil, nil
	})
	markJobSucceeded(t, ctx, ns, upJobName)

	// Wait for the run to actually request the clear before flipping the ack
	// back to false. Flipping it early would race the binding's own "a
	// previously-acked pod looks unacked again" re-signal logic (meant for a
	// new replica joining mid-signal), and the clear would never be seen as
	// requested since the mutator only promotes Acked/AckTimeout -> ClearSignalSent.
	eventually(t, 10*time.Second, func() (bool, error) {
		var got mongodbv1alpha1.MongoDBWorkloadBinding
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(binding), &got); err != nil {
			return false, err
		}
		return got.Status.PerDatabase[dbName].ReadonlyState == mongodbv1alpha1.ReadonlyStateClearSignalSent, nil
	})
	ackPod(t, ctx, pod.Name, ns, dbName, false)

	eventually(t, 10*time.Second, func() (bool, error) {
		var got mongodbv1alpha1.MongoDBTarget
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(target), &got); err != nil {
			return false, err
		}
		dbStatus := got.Status.MatchedDatabases[dbName]
		return dbStatus.Phase == mongodbv1alpha1.MongoDBTargetPhaseIdle && dbStatus.AppliedVersion == 1, nil
	})
}
