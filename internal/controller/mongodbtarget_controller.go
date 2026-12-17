package controller

import (
	"context"
	"fmt"
	"regexp"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"

	mongodbv1alpha1 "github.com/jordanp/mongodb-operator/api/v1alpha1"
)

// discoveryPollInterval is how often a MongoDBTarget re-lists databases on
// its connection, to notice tenants created or dropped since the last pass.
// The first discovery for a new target happens immediately on creation,
// independent of this interval - controller-runtime reconciles once right
// away on any create event.
const discoveryPollInterval = 30 * time.Second

// systemDatabases are never matched by any selector, even an overly broad one.
var systemDatabases = map[string]bool{"admin": true, "local": true, "config": true}

// MongoDBTargetReconciler is "these are my tenant databases" made real: it
// connects read-only to the MongoDBConnection a target references, lists the
// real databases found there, and records which ones match the target's
// selector in status.matchedDatabases.
//
// It never writes to Mongo - only migration Jobs do that - and it never
// removes an entry for a database that stops matching on a later pass, so an
// in-flight SchemaMigrationRun against it is never disturbed by discovery
// alone (see DESIGN.md). Removing stale entries once nothing references them
// is a deliberate gap in this first cut, not an oversight.
type MongoDBTargetReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
}

// +kubebuilder:rbac:groups=mongodb.example.com,resources=mongodbtargets,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=mongodb.example.com,resources=mongodbtargets/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=mongodb.example.com,resources=mongodbconnections,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

func (r *MongoDBTargetReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	var target mongodbv1alpha1.MongoDBTarget
	if err := r.Get(ctx, req.NamespacedName, &target); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	var connection mongodbv1alpha1.MongoDBConnection
	if err := r.Get(ctx, types.NamespacedName{Namespace: target.Namespace, Name: target.Spec.ConnectionRef.Name}, &connection); err != nil {
		if apierrors.IsNotFound(err) {
			logger.Info("connection not found, waiting", "connection", target.Spec.ConnectionRef.Name)
			return ctrl.Result{RequeueAfter: discoveryPollInterval}, nil
		}
		return ctrl.Result{}, err
	}

	uri, err := r.connectionURI(ctx, &connection)
	if err != nil {
		if statusErr := r.recordDiscoveryError(ctx, &target, err); statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		return ctrl.Result{RequeueAfter: discoveryPollInterval}, nil
	}

	matched, err := r.listMatchingDatabases(ctx, uri, target.Spec.DatabaseSelector)
	if err != nil {
		if statusErr := r.recordDiscoveryError(ctx, &target, err); statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		return ctrl.Result{RequeueAfter: discoveryPollInterval}, nil
	}

	if err := r.mergeMatchedDatabases(ctx, &target, matched); err != nil {
		return ctrl.Result{}, err
	}

	logger.V(1).Info("reconciled MongoDBTarget", "matched", len(matched))
	return ctrl.Result{RequeueAfter: discoveryPollInterval}, nil
}

// connectionURI resolves the connection string a MongoDBConnection points
// at. The Secret is expected to carry it under the key "uri" - the same
// convention SchemaMigrationRun's Jobs rely on via EnvFrom.
func (r *MongoDBTargetReconciler) connectionURI(ctx context.Context, connection *mongodbv1alpha1.MongoDBConnection) (string, error) {
	ns := connection.Spec.ConnectionSecretRef.Namespace
	if ns == "" {
		ns = connection.Namespace
	}
	var secret corev1.Secret
	if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: connection.Spec.ConnectionSecretRef.Name}, &secret); err != nil {
		return "", err
	}
	uri, ok := secret.Data["uri"]
	if !ok {
		return "", fmt.Errorf("secret %s/%s has no \"uri\" key", ns, connection.Spec.ConnectionSecretRef.Name)
	}
	return string(uri), nil
}

// listMatchingDatabases connects read-only, lists every real database on the
// cluster, and returns the ones selector matches. TLS/CA support is not
// wired up in this first cut - DatabaseSelector.NamePattern/Names only.
func (r *MongoDBTargetReconciler) listMatchingDatabases(ctx context.Context, uri string, selector mongodbv1alpha1.DatabaseSelector) ([]string, error) {
	connectCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	mongoClient, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	defer func() { _ = mongoClient.Disconnect(context.Background()) }()

	all, err := mongoClient.ListDatabaseNames(connectCtx, bson.D{})
	if err != nil {
		return nil, fmt.Errorf("listDatabaseNames: %w", err)
	}

	var pattern *regexp.Regexp
	if selector.NamePattern != "" {
		pattern, err = regexp.Compile(selector.NamePattern)
		if err != nil {
			return nil, fmt.Errorf("invalid databaseSelector.namePattern: %w", err)
		}
	}
	exact := make(map[string]bool, len(selector.Names))
	for _, n := range selector.Names {
		exact[n] = true
	}

	var matched []string
	for _, name := range all {
		if systemDatabases[name] {
			continue
		}
		if (pattern != nil && pattern.MatchString(name)) || exact[name] {
			matched = append(matched, name)
		}
	}
	return matched, nil
}

// mergeMatchedDatabases unions newly matched database names into the
// target's status, leaving any existing entry's lock/version state alone,
// and retries on write conflicts since SchemaMigrationRun also writes into
// individual entries of this same map concurrently. Emits an audit event
// only when at least one database is newly discovered - this reconciles
// every 30s regardless, and an event on every no-op pass would be noise.
func (r *MongoDBTargetReconciler) mergeMatchedDatabases(ctx context.Context, target *mongodbv1alpha1.MongoDBTarget, matched []string) error {
	var newlyAdded []string
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		newlyAdded = nil
		var t mongodbv1alpha1.MongoDBTarget
		if err := r.Get(ctx, types.NamespacedName{Namespace: target.Namespace, Name: target.Name}, &t); err != nil {
			return err
		}
		if t.Status.MatchedDatabases == nil {
			t.Status.MatchedDatabases = map[string]mongodbv1alpha1.MatchedDatabaseStatus{}
		}
		for _, name := range matched {
			if _, exists := t.Status.MatchedDatabases[name]; !exists {
				t.Status.MatchedDatabases[name] = mongodbv1alpha1.MatchedDatabaseStatus{Phase: mongodbv1alpha1.MongoDBTargetPhaseIdle}
				newlyAdded = append(newlyAdded, name)
			}
		}
		now := metav1.Now()
		t.Status.LastDiscoveredAt = &now
		setCondition(&t.Status.Conditions, "Ready", true, "Discovered", fmt.Sprintf("%d databases matched", len(matched)))
		return r.Status().Update(ctx, &t)
	})
	if err == nil && len(newlyAdded) > 0 {
		r.Recorder.Eventf(target, corev1.EventTypeNormal, "DatabasesDiscovered", "newly matched: %v", newlyAdded)
	}
	return err
}

// recordDiscoveryError emits a Warning event only the first time discovery
// starts failing (Ready flips True/Unknown -> False), not on every repeat
// of an ongoing failure at the 30s poll interval.
func (r *MongoDBTargetReconciler) recordDiscoveryError(ctx context.Context, target *mongodbv1alpha1.MongoDBTarget, discoverErr error) error {
	wasAlreadyFailing := apimeta.IsStatusConditionFalse(target.Status.Conditions, "Ready")
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var t mongodbv1alpha1.MongoDBTarget
		if err := r.Get(ctx, types.NamespacedName{Namespace: target.Namespace, Name: target.Name}, &t); err != nil {
			return err
		}
		setCondition(&t.Status.Conditions, "Ready", false, "DiscoveryFailed", discoverErr.Error())
		return r.Status().Update(ctx, &t)
	})
	if err == nil && !wasAlreadyFailing {
		r.Recorder.Eventf(target, corev1.EventTypeWarning, "DiscoveryFailed", "%v", discoverErr)
	}
	return err
}

// SetupWithManager wires this reconciler into the manager. It also watches
// MongoDBConnection so a credential or connection change is picked up by
// every target referencing it, without waiting for the poll interval.
func (r *MongoDBTargetReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&mongodbv1alpha1.MongoDBTarget{}).
		Watches(
			&mongodbv1alpha1.MongoDBConnection{},
			handler.EnqueueRequestsFromMapFunc(r.targetsReferencingConnection),
		).
		Complete(r)
}

func (r *MongoDBTargetReconciler) targetsReferencingConnection(ctx context.Context, obj client.Object) []ctrl.Request {
	connection, ok := obj.(*mongodbv1alpha1.MongoDBConnection)
	if !ok {
		return nil
	}
	var targets mongodbv1alpha1.MongoDBTargetList
	if err := r.List(ctx, &targets, client.InNamespace(connection.Namespace)); err != nil {
		return nil
	}
	var requests []ctrl.Request
	for i := range targets.Items {
		tg := &targets.Items[i]
		if tg.Spec.ConnectionRef.Name == connection.Name {
			requests = append(requests, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: tg.Namespace, Name: tg.Name}})
		}
	}
	return requests
}
