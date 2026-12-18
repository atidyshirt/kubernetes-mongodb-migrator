package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"

	mongodbv1alpha1 "github.com/jordanp/mongodb-operator/api/v1alpha1"
)

// SchemaMigrationReconciler fans a SchemaMigration out into one SchemaMigrationRun
// per real database matched by spec.targetSelector, always, even when there is
// only one match. Each matched MongoDBTarget may itself resolve to many real
// databases (MongoDBTargetStatus.MatchedDatabases); a run is created for every
// (target, database) pair found there - never for a target with no matches yet.
// It never runs migration steps itself; see SchemaMigrationRunReconciler for the
// state machine. All objects are assumed to live in one namespace.
type SchemaMigrationReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
}

// +kubebuilder:rbac:groups=mongodb.example.com,resources=schemamigrations,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=mongodb.example.com,resources=schemamigrations/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=mongodb.example.com,resources=mongodbtargets,verbs=get;list;watch
// +kubebuilder:rbac:groups=mongodb.example.com,resources=mongodbworkloadbindings,verbs=get;list;watch
// +kubebuilder:rbac:groups=mongodb.example.com,resources=schemamigrationruns,verbs=get;list;watch;create
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

func (r *SchemaMigrationReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	var migration mongodbv1alpha1.SchemaMigration
	if err := r.Get(ctx, req.NamespacedName, &migration); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	selector, err := metav1.LabelSelectorAsSelector(&migration.Spec.TargetSelector)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("invalid targetSelector: %w", err)
	}

	var targets mongodbv1alpha1.MongoDBTargetList
	if err := r.List(ctx, &targets, client.InNamespace(migration.Namespace), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		return ctrl.Result{}, err
	}

	var existingRuns mongodbv1alpha1.SchemaMigrationRunList
	if err := r.List(ctx, &existingRuns, client.InNamespace(migration.Namespace),
		client.MatchingLabels{LabelSchemaMigration: migration.Name}); err != nil {
		return ctrl.Result{}, err
	}
	runByTargetAndDB := make(map[string]*mongodbv1alpha1.SchemaMigrationRun, len(existingRuns.Items))
	failedCount := int32(0)
	activeCount := int32(0)
	for i := range existingRuns.Items {
		run := &existingRuns.Items[i]
		runByTargetAndDB[targetDatabaseKey(run.Spec.TargetRef.Name, run.Spec.DatabaseName)] = run
		switch run.Status.Phase {
		case mongodbv1alpha1.RunPhaseFailed, mongodbv1alpha1.RunPhaseRollbackFailed:
			failedCount++
		}
		if !runFinished(run.Status.Phase) {
			activeCount++
		}
	}
	waitingForSlot := false

	// The failure budget only stops NEW runs from being created. Runs already in
	// progress are never touched by this check.
	circuitOpen := migration.Spec.MaxFailures > 0 && failedCount >= migration.Spec.MaxFailures

	status := migration.Status
	status.Succeeded, status.Failed, status.Pending, status.RollingBack = 0, 0, 0, 0
	status.RunRefs = nil
	status.Total = 0

	for i := range targets.Items {
		target := &targets.Items[i]
		for dbName := range target.Status.MatchedDatabases {
			status.Total++
			runName := runNameFor(migration.Name, target.Name, dbName)

			existing, ok := runByTargetAndDB[targetDatabaseKey(target.Name, dbName)]
			if !ok {
				if circuitOpen {
					status.Pending++
					status.RunRefs = append(status.RunRefs, mongodbv1alpha1.SchemaMigrationRunRef{
						Name: runName, TargetName: target.Name, DatabaseName: dbName, Phase: "NotStarted",
					})
					continue
				}
				if limit := migration.Spec.MaxConcurrentRuns; limit > 0 && activeCount >= limit {
					waitingForSlot = true
					status.Pending++
					status.RunRefs = append(status.RunRefs, mongodbv1alpha1.SchemaMigrationRunRef{
						Name: runName, TargetName: target.Name, DatabaseName: dbName, Phase: "NotStarted",
					})
					continue
				}
				activeCount++
				err := r.createRun(ctx, &migration, target, dbName, runName)
				if err != nil && !apierrors.IsAlreadyExists(err) {
					return ctrl.Result{}, err
				}
				if err == nil {
					r.Recorder.Eventf(&migration, corev1.EventTypeNormal, "RunCreated", "created SchemaMigrationRun %s for target %s, database %s", runName, target.Name, dbName)
				}
				status.Pending++
				status.RunRefs = append(status.RunRefs, mongodbv1alpha1.SchemaMigrationRunRef{
					Name: runName, TargetName: target.Name, DatabaseName: dbName, Phase: string(mongodbv1alpha1.RunPhasePending),
				})
				continue
			}

			phase := existing.Status.Phase
			status.RunRefs = append(status.RunRefs, mongodbv1alpha1.SchemaMigrationRunRef{
				Name: existing.Name, TargetName: target.Name, DatabaseName: dbName, Phase: string(phase),
			})
			switch phase {
			case mongodbv1alpha1.RunPhaseSucceeded, mongodbv1alpha1.RunPhaseReadyToResume:
				status.Succeeded++
			case mongodbv1alpha1.RunPhaseFailed, mongodbv1alpha1.RunPhaseRollbackFailed, mongodbv1alpha1.RunPhaseRolledBack:
				status.Failed++
			case mongodbv1alpha1.RunPhaseRollingBack:
				status.RollingBack++
			default:
				status.Pending++
			}
		}
	}

	allSucceeded := status.Total > 0 && status.Succeeded == status.Total
	setCondition(&status.Conditions, "AllSucceeded", allSucceeded, "Reconciled",
		fmt.Sprintf("%d/%d runs succeeded", status.Succeeded, status.Total))
	setCondition(&status.Conditions, "HasFailures", status.Failed > 0, "Reconciled",
		fmt.Sprintf("%d runs failed", status.Failed))

	migration.Status = status
	if err := r.Status().Update(ctx, &migration); err != nil {
		return ctrl.Result{}, err
	}

	logger.V(1).Info("reconciled SchemaMigration", "total", status.Total, "succeeded", status.Succeeded, "failed", status.Failed)
	if waitingForSlot {
		return ctrl.Result{RequeueAfter: quiescePollInterval}, nil
	}
	return ctrl.Result{}, nil
}

// runFinished reports whether a run holds no lock and starts no more Jobs.
func runFinished(phase mongodbv1alpha1.SchemaMigrationRunPhase) bool {
	switch phase {
	case mongodbv1alpha1.RunPhaseReadyToResume, mongodbv1alpha1.RunPhaseRolledBack, mongodbv1alpha1.RunPhaseRollbackFailed:
		return true
	}
	return false
}

func (r *SchemaMigrationReconciler) createRun(ctx context.Context, migration *mongodbv1alpha1.SchemaMigration, target *mongodbv1alpha1.MongoDBTarget, databaseName, runName string) error {
	var bindingRefs []string
	if migration.Spec.Quiesce.Required {
		var err error
		if bindingRefs, err = r.resolveBindingRefs(ctx, migration); err != nil {
			return err
		}
		if len(bindingRefs) == 0 {
			return fmt.Errorf("quiesce is required, but bindingSelector matches no MongoDBWorkloadBinding")
		}
	}

	run := &mongodbv1alpha1.SchemaMigrationRun{
		ObjectMeta: metav1.ObjectMeta{
			Name:      runName,
			Namespace: migration.Namespace,
			Labels: map[string]string{
				LabelSchemaMigration: migration.Name,
				LabelTarget:          target.Name,
			},
		},
		Spec: mongodbv1alpha1.SchemaMigrationRunSpec{
			TargetRef:             corev1.LocalObjectReference{Name: target.Name},
			DatabaseName:          databaseName,
			Collections:           migration.Spec.Collections,
			Version:               migration.Spec.Version,
			Image:                 migration.Spec.Image,
			Steps:                 migration.Spec.Steps,
			BackoffLimit:          migration.Spec.BackoffLimit,
			ActiveDeadlineSeconds: migration.Spec.ActiveDeadlineSeconds,
			RollbackPolicy:        migration.Spec.RollbackPolicy,
			Quiesce: mongodbv1alpha1.RunQuiesceSpec{
				Required:          migration.Spec.Quiesce.Required,
				AckTimeoutSeconds: migration.Spec.Quiesce.AckTimeoutSeconds,
				BindingRefs:       bindingRefs,
			},
		},
	}
	if err := controllerutil.SetControllerReference(migration, run, r.Scheme); err != nil {
		return err
	}
	return r.Create(ctx, run)
}

func (r *SchemaMigrationReconciler) resolveBindingRefs(ctx context.Context, migration *mongodbv1alpha1.SchemaMigration) ([]string, error) {
	if migration.Spec.Quiesce.BindingSelector == nil {
		return nil, nil
	}
	selector, err := metav1.LabelSelectorAsSelector(migration.Spec.Quiesce.BindingSelector)
	if err != nil {
		return nil, fmt.Errorf("invalid quiesce.bindingSelector: %w", err)
	}
	var bindings mongodbv1alpha1.MongoDBWorkloadBindingList
	if err := r.List(ctx, &bindings, client.InNamespace(migration.Namespace), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		return nil, err
	}
	refs := make([]string, 0, len(bindings.Items))
	for _, b := range bindings.Items {
		refs = append(refs, b.Name)
	}
	return refs, nil
}

var invalidK8sNameChars = regexp.MustCompile(`[^a-z0-9.-]+`)

// sanitizeForK8sName adapts an arbitrary real database name (Mongo allows
// uppercase letters and other characters a Kubernetes object name does not)
// into something that satisfies the lowercase RFC 1123 subdomain rule
// object names require. It is lossy by design - it exists only to build a
// readable, likely-unique object name; run.Spec.DatabaseName carries the
// exact, unmodified real name everywhere that matters.
func sanitizeForK8sName(name string) string {
	name = invalidK8sNameChars.ReplaceAllString(strings.ToLower(name), "-")
	name = strings.Trim(name, "-.")
	if name == "" {
		name = "db"
	}
	return name
}

// maxRunNameLength leaves room for the Job's "-down" suffix: a Job's name is
// also a label value on its Pods, and those stop at 63 characters.
const maxRunNameLength = 63 - len("-down")

func runNameFor(migrationName, targetName, databaseName string) string {
	sanitized := sanitizeForK8sName(databaseName)
	name := fmt.Sprintf("%s-%s-%s", migrationName, targetName, sanitized)
	if len(name) <= maxRunNameLength && sanitized == databaseName {
		return name
	}
	// Without the hash, names cut to the same prefix, or databases that differ
	// only in characters Kubernetes does not allow, would share one run.
	sum := sha256.Sum256([]byte(migrationName + "/" + targetName + "/" + databaseName))
	suffix := "-" + hex.EncodeToString(sum[:])[:10]
	if limit := maxRunNameLength - len(suffix); len(name) > limit {
		name = name[:limit]
	}
	return strings.Trim(name, "-.") + suffix
}

func targetDatabaseKey(targetName, databaseName string) string {
	return targetName + "/" + databaseName
}

// SetupWithManager wires this reconciler into the manager. It also watches
// MongoDBTarget objects so a target created after the SchemaMigration exists
// still gets its own run, without anyone touching the SchemaMigration itself.
func (r *SchemaMigrationReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&mongodbv1alpha1.SchemaMigration{}).
		Owns(&mongodbv1alpha1.SchemaMigrationRun{}).
		Watches(
			&mongodbv1alpha1.MongoDBTarget{},
			handler.EnqueueRequestsFromMapFunc(r.migrationsMatchingTarget),
		).
		Complete(r)
}

func (r *SchemaMigrationReconciler) migrationsMatchingTarget(ctx context.Context, obj client.Object) []ctrl.Request {
	target, ok := obj.(*mongodbv1alpha1.MongoDBTarget)
	if !ok {
		return nil
	}
	var migrations mongodbv1alpha1.SchemaMigrationList
	if err := r.List(ctx, &migrations, client.InNamespace(target.Namespace)); err != nil {
		return nil
	}
	var requests []ctrl.Request
	for i := range migrations.Items {
		m := &migrations.Items[i]
		selector, err := metav1.LabelSelectorAsSelector(&m.Spec.TargetSelector)
		if err != nil {
			continue
		}
		if selector.Matches(labelsFromMap(target.Labels)) {
			requests = append(requests, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(m)})
		}
	}
	return requests
}
