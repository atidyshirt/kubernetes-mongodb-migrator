// Package framework provides the shared plumbing for the e2e suite: a
// client against whatever cluster the current kubeconfig context points at,
// and per-test namespace helpers - mirroring devspace's e2e/kube package
// (https://github.com/devspace-sh/devspace/blob/main/e2e/kube/kube.go).
//
// This package never creates or destroys the cluster itself; that is
// hack/kind-e2e.sh's job, run once before `go test ./test/e2e/...`. The
// same separation devspace's own e2e README describes: "make sure you have
// a cluster, then run ginkgo."
package framework

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	mongodbv1alpha1 "github.com/jordanp/mongodb-operator/api/v1alpha1"
)

const (
	// MongoURI is the in-cluster address of the one shared MongoDB that
	// hack/kind-e2e.sh deploys into the default namespace. Every test case
	// points its own per-namespace MongoDBConnection at this same address.
	MongoURI = "mongodb://mongo.default.svc.cluster.local:27017"
	// FakeMigrateImage is the test fixture image under test/e2e/fixtures.
	FakeMigrateImage = "fake-migrate:e2e"
	// SharedNamespace is where the one shared MongoDB Deployment lives.
	SharedNamespace = "default"
)

// KubeHelper wraps a typed client against the current kubeconfig context.
type KubeHelper struct {
	Client     client.Client
	ClientSet  kubernetes.Interface
	RestConfig *rest.Config
}

// NewKubeHelper builds a fresh KubeHelper, the same way devspace's
// kube.NewKubeHelper() is called fresh in each test's BeforeEach rather than
// shared globally.
func NewKubeHelper() (*KubeHelper, error) {
	cfg, err := ctrl.GetConfig()
	if err != nil {
		return nil, fmt.Errorf("load kubeconfig: %w", err)
	}

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return nil, err
	}
	if err := mongodbv1alpha1.AddToScheme(scheme); err != nil {
		return nil, err
	}

	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("build client: %w", err)
	}

	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("build clientset: %w", err)
	}

	return &KubeHelper{Client: c, ClientSet: cs, RestConfig: cfg}, nil
}

// CreateNamespace creates a namespace named "<prefix>-<5 random hex chars>"
// and returns its name, mirroring devspace's KubeHelper.CreateNamespace.
func (k *KubeHelper) CreateNamespace(ctx context.Context, prefix string) (string, error) {
	name := fmt.Sprintf("%s-%05x", prefix, rand.Intn(0xFFFFF))
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if err := k.Client.Create(ctx, ns); err != nil && !kerrors.IsAlreadyExists(err) {
		return "", err
	}
	return name, nil
}

// DeleteNamespace deletes a namespace without waiting for it to finish
// terminating - the next test case's namespace has a different random
// name, so it cannot collide with a still-terminating one.
func (k *KubeHelper) DeleteNamespace(ctx context.Context, name string) error {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if err := k.Client.Delete(ctx, ns); err != nil && !kerrors.IsNotFound(err) {
		return err
	}
	return nil
}

// Exec runs command inside a running Pod's container and returns its
// stdout/stderr, the same mechanism `kubectl exec` uses under the hood.
func (k *KubeHelper) Exec(ctx context.Context, namespace, podName, container string, command []string) (string, string, error) {
	req := k.ClientSet.CoreV1().RESTClient().Post().
		Resource("pods").
		Name(podName).
		Namespace(namespace).
		SubResource("exec")
	req.VersionedParams(&corev1.PodExecOptions{
		Container: container,
		Command:   command,
		Stdout:    true,
		Stderr:    true,
	}, clientgoscheme.ParameterCodec)

	executor, err := remotecommand.NewSPDYExecutor(k.RestConfig, "POST", req.URL())
	if err != nil {
		return "", "", fmt.Errorf("build executor: %w", err)
	}

	var stdout, stderr bytes.Buffer
	err = executor.StreamWithContext(ctx, remotecommand.StreamOptions{
		Stdout: &stdout,
		Stderr: &stderr,
	})
	return stdout.String(), stderr.String(), err
}

// MongoPodName finds the one Pod running the shared MongoDB.
func (k *KubeHelper) MongoPodName(ctx context.Context) (string, error) {
	var pods corev1.PodList
	if err := k.Client.List(ctx, &pods, client.InNamespace(SharedNamespace), client.MatchingLabels{"app": "mongo"}); err != nil {
		return "", err
	}
	if len(pods.Items) == 0 {
		return "", fmt.Errorf("no mongo pod found in namespace %s", SharedNamespace)
	}
	return pods.Items[0].Name, nil
}

// SeedDatabase makes a real database exist by inserting one document into
// one of its collections - Mongo only materializes a database once
// something is written to it.
func (k *KubeHelper) SeedDatabase(ctx context.Context, database string, collections ...string) error {
	mongoPod, err := k.MongoPodName(ctx)
	if err != nil {
		return err
	}
	for _, coll := range collections {
		script := fmt.Sprintf("db.getSiblingDB('%s').%s.insertOne({seed: true})", database, coll)
		_, stderr, err := k.Exec(ctx, SharedNamespace, mongoPod, "mongo", []string{"mongosh", "--quiet", "--eval", script})
		if err != nil {
			return fmt.Errorf("seed %s.%s: %w (%s)", database, coll, err, stderr)
		}
	}
	return nil
}

// PatchPodAnnotation sets one annotation on a Pod - this is how a test
// simulates an app acking the read-only handshake (see DESIGN.md section E).
func (k *KubeHelper) PatchPodAnnotation(ctx context.Context, namespace, name, key, value string) error {
	var pod corev1.Pod
	if err := k.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &pod); err != nil {
		return err
	}
	patch := client.MergeFrom(pod.DeepCopy())
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations[key] = value
	return k.Client.Patch(ctx, &pod, patch)
}

// WaitForPodReady polls until a Pod reports Ready=True.
func (k *KubeHelper) WaitForPodReady(ctx context.Context, namespace, name string) error {
	return wait.PollUntilContextTimeout(ctx, 2*time.Second, 60*time.Second, true, func(ctx context.Context) (bool, error) {
		var pod corev1.Pod
		if err := k.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &pod); err != nil {
			return false, nil
		}
		for _, c := range pod.Status.Conditions {
			if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
				return true, nil
			}
		}
		return false, nil
	})
}

// WaitForJobComplete polls until a Job reports Complete, or returns an
// error as soon as it reports Failed. Tolerates the Job not existing yet,
// since it may not have been created by the moment this starts polling.
func (k *KubeHelper) WaitForJobComplete(ctx context.Context, namespace, name string) error {
	return wait.PollUntilContextTimeout(ctx, 2*time.Second, 90*time.Second, true, func(ctx context.Context) (bool, error) {
		var job batchv1.Job
		if err := k.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &job); err != nil {
			return false, nil
		}
		for _, c := range job.Status.Conditions {
			if c.Type == batchv1.JobFailed && c.Status == corev1.ConditionTrue {
				return false, fmt.Errorf("job %s/%s failed", namespace, name)
			}
			if c.Type == batchv1.JobComplete && c.Status == corev1.ConditionTrue {
				return true, nil
			}
		}
		return job.Status.Succeeded > 0, nil
	})
}

// WaitForSingleRun polls until exactly one SchemaMigrationRun exists for the
// given parent SchemaMigration name, and returns it. Letting the operator's
// own naming (runNameFor/sanitizeForK8sName) decide the object name, rather
// than re-implementing that sanitization in test code, is deliberate - it's
// what the label selector is for.
func (k *KubeHelper) WaitForSingleRun(ctx context.Context, namespace, migrationName string) (*mongodbv1alpha1.SchemaMigrationRun, error) {
	var found *mongodbv1alpha1.SchemaMigrationRun
	err := wait.PollUntilContextTimeout(ctx, 2*time.Second, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		var runs mongodbv1alpha1.SchemaMigrationRunList
		if err := k.Client.List(ctx, &runs, client.InNamespace(namespace), client.MatchingLabels{"mongodb.example.com/schema-migration": migrationName}); err != nil {
			return false, err
		}
		if len(runs.Items) != 1 {
			return false, nil
		}
		found = &runs.Items[0]
		return true, nil
	})
	return found, err
}

// WaitForNRuns polls until exactly n SchemaMigrationRuns exist for the given
// parent SchemaMigration name.
func (k *KubeHelper) WaitForNRuns(ctx context.Context, namespace, migrationName string, n int) ([]mongodbv1alpha1.SchemaMigrationRun, error) {
	var found []mongodbv1alpha1.SchemaMigrationRun
	err := wait.PollUntilContextTimeout(ctx, 2*time.Second, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		var runs mongodbv1alpha1.SchemaMigrationRunList
		if err := k.Client.List(ctx, &runs, client.InNamespace(namespace), client.MatchingLabels{"mongodb.example.com/schema-migration": migrationName}); err != nil {
			return false, err
		}
		if len(runs.Items) != n {
			return false, nil
		}
		found = runs.Items
		return true, nil
	})
	return found, err
}

// WaitForMatchedDatabasePhase polls a MongoDBTarget until one of its
// matched databases reports the given phase.
func (k *KubeHelper) WaitForMatchedDatabasePhase(ctx context.Context, namespace, targetName, database, phase string) error {
	return wait.PollUntilContextTimeout(ctx, 2*time.Second, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		var target mongodbv1alpha1.MongoDBTarget
		if err := k.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: targetName}, &target); err != nil {
			return false, nil
		}
		return string(target.Status.MatchedDatabases[database].Phase) == phase, nil
	})
}

// WaitForAppliedVersion polls a MongoDBTarget until one of its matched
// databases reports the given applied version.
func (k *KubeHelper) WaitForAppliedVersion(ctx context.Context, namespace, targetName, database string, version int64) error {
	return wait.PollUntilContextTimeout(ctx, 2*time.Second, 60*time.Second, true, func(ctx context.Context) (bool, error) {
		var target mongodbv1alpha1.MongoDBTarget
		if err := k.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: targetName}, &target); err != nil {
			return false, nil
		}
		return target.Status.MatchedDatabases[database].AppliedVersion == version, nil
	})
}

// WaitForRunPhase polls a SchemaMigrationRun until it reports the given phase.
func (k *KubeHelper) WaitForRunPhase(ctx context.Context, namespace, name, phase string) error {
	return wait.PollUntilContextTimeout(ctx, 2*time.Second, 60*time.Second, true, func(ctx context.Context) (bool, error) {
		var run mongodbv1alpha1.SchemaMigrationRun
		if err := k.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &run); err != nil {
			return false, nil
		}
		return string(run.Status.Phase) == phase, nil
	})
}

// WaitForBindingReadonlyState polls a MongoDBWorkloadBinding until one of
// its tracked databases reports the given readonlyState.
func (k *KubeHelper) WaitForBindingReadonlyState(ctx context.Context, namespace, bindingName, database, state string) error {
	return wait.PollUntilContextTimeout(ctx, 2*time.Second, 60*time.Second, true, func(ctx context.Context) (bool, error) {
		var binding mongodbv1alpha1.MongoDBWorkloadBinding
		if err := k.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: bindingName}, &binding); err != nil {
			return false, nil
		}
		return string(binding.Status.PerDatabase[database].ReadonlyState) == state, nil
	})
}
