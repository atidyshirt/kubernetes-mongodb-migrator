package controller

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go/modules/mongodb"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	mongodbv1alpha1 "github.com/jordanp/mongodb-operator/api/v1alpha1"
)

// These are acceptance-style tests: a real API server (envtest - kube-apiserver
// + etcd, no kubelet or Job controller) backs the CRD workflow, and a real
// MongoDB (testcontainers) backs live database discovery. Anything a real
// cluster would normally do on our behalf that envtest cannot - actually
// running a Job's pod and reporting its status, for instance - is simulated
// directly by patching status, the same way the real component would.

const testNamespace = "default"

var (
	testEnv     *envtest.Environment
	k8sClient   client.Client
	testScheme  = runtime.NewScheme()
	mongoURI    string
	mongoClient *mongo.Client
)

func TestMain(m *testing.M) {
	logf.SetLogger(zap.New(zap.WriteTo(os.Stdout), zap.UseDevMode(true)))

	utilruntime.Must(clientgoscheme.AddToScheme(testScheme))
	utilruntime.Must(mongodbv1alpha1.AddToScheme(testScheme))

	ctx := context.Background()

	mongoContainer, err := mongodb.Run(ctx, "mongo:7")
	if err != nil {
		fmt.Fprintln(os.Stderr, "failed to start mongodb testcontainer:", err)
		os.Exit(1)
	}
	mongoURI, err = mongoContainer.ConnectionString(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "failed to get mongodb connection string:", err)
		os.Exit(1)
	}
	mongoClient, err = mongo.Connect(options.Client().ApplyURI(mongoURI))
	if err != nil {
		fmt.Fprintln(os.Stderr, "failed to connect to mongodb testcontainer:", err)
		os.Exit(1)
	}
	if err := mongoClient.Ping(ctx, nil); err != nil {
		fmt.Fprintln(os.Stderr, "failed to ping mongodb testcontainer:", err)
		os.Exit(1)
	}

	testEnv = &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
	}

	cfg, err := testEnv.Start()
	if err != nil {
		fmt.Fprintln(os.Stderr, "failed to start envtest:", err)
		os.Exit(1)
	}

	k8sClient, err = client.New(cfg, client.Options{Scheme: testScheme})
	if err != nil {
		fmt.Fprintln(os.Stderr, "failed to create client:", err)
		os.Exit(1)
	}

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  testScheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "failed to create manager:", err)
		os.Exit(1)
	}

	if err := (&MongoDBTargetReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme(), Recorder: mgr.GetEventRecorderFor("mongodbtarget-controller")}).SetupWithManager(mgr); err != nil {
		fmt.Fprintln(os.Stderr, "failed to set up MongoDBTarget controller:", err)
		os.Exit(1)
	}
	if err := (&SchemaMigrationReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme(), Recorder: mgr.GetEventRecorderFor("schemamigration-controller")}).SetupWithManager(mgr); err != nil {
		fmt.Fprintln(os.Stderr, "failed to set up SchemaMigration controller:", err)
		os.Exit(1)
	}
	if err := (&SchemaMigrationRunReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme(), Recorder: mgr.GetEventRecorderFor("schemamigrationrun-controller")}).SetupWithManager(mgr); err != nil {
		fmt.Fprintln(os.Stderr, "failed to set up SchemaMigrationRun controller:", err)
		os.Exit(1)
	}
	if err := (&MongoDBWorkloadBindingReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme(), Recorder: mgr.GetEventRecorderFor("mongodbworkloadbinding-controller")}).SetupWithManager(mgr); err != nil {
		fmt.Fprintln(os.Stderr, "failed to set up MongoDBWorkloadBinding controller:", err)
		os.Exit(1)
	}
	mgrCtx, cancel := context.WithCancel(context.Background())
	mgrDone := make(chan error, 1)
	go func() { mgrDone <- mgr.Start(mgrCtx) }()

	// Give the manager's informer caches a moment to perform their initial sync.
	time.Sleep(2 * time.Second)

	code := m.Run()

	cancel()
	select {
	case <-mgrDone:
	case <-time.After(10 * time.Second):
	}
	if err := testEnv.Stop(); err != nil {
		fmt.Fprintln(os.Stderr, "failed to stop envtest:", err)
	}
	if err := mongoClient.Disconnect(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "failed to disconnect mongo client:", err)
	}
	if err := mongoContainer.Terminate(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "failed to terminate mongodb testcontainer:", err)
	}
	os.Exit(code)
}

// eventually polls check until it returns (true, nil) or timeout elapses.
func eventually(t *testing.T, timeout time.Duration, check func() (bool, error)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		ok, err := check()
		if err == nil && ok {
			return
		}
		lastErr = err
		if time.Now().After(deadline) {
			if lastErr != nil {
				t.Fatalf("condition not met before timeout: %v", lastErr)
			}
			t.Fatalf("condition not met before timeout")
		}
		time.Sleep(200 * time.Millisecond)
	}
}
