package controller

import (
	"context"
	"fmt"
	"reflect"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	mongodbv1alpha1 "github.com/jordanp/mongodb-operator/api/v1alpha1"
)

// quiescePollInterval is how often the run controller re-checks binding ack state
// and Job status while waiting. The Job and target watches (see SetupWithManager)
// usually trigger a reconcile sooner; this is the fallback.
const quiescePollInterval = 3 * time.Second

const defaultAckTimeout = 90 * time.Second

// SchemaMigrationRunReconciler drives the full state machine for one migration
// against exactly one real database matched by a MongoDBTarget's selector.
// Lock and version state live in that target's status, keyed by database
// name (MongoDBTargetStatus.MatchedDatabases), not as flat fields, since one
// target can match many databases. See DESIGN.md section C.
type SchemaMigrationRunReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
}

// +kubebuilder:rbac:groups=mongodb.example.com,resources=schemamigrationruns,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=mongodb.example.com,resources=schemamigrationruns/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=mongodb.example.com,resources=mongodbtargets,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=mongodb.example.com,resources=mongodbtargets/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=mongodb.example.com,resources=mongodbconnections,verbs=get;list;watch
// +kubebuilder:rbac:groups=mongodb.example.com,resources=mongodbworkloadbindings,verbs=get;list;watch
// +kubebuilder:rbac:groups=mongodb.example.com,resources=mongodbworkloadbindings/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

func (r *SchemaMigrationRunReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	var run mongodbv1alpha1.SchemaMigrationRun
	if err := r.Get(ctx, req.NamespacedName, &run); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	var target mongodbv1alpha1.MongoDBTarget
	if err := r.Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: run.Spec.TargetRef.Name}, &target); err != nil {
		if apierrors.IsNotFound(err) {
			logger.Info("target not found, waiting", "target", run.Spec.TargetRef.Name)
			return ctrl.Result{RequeueAfter: quiescePollInterval}, nil
		}
		return ctrl.Result{}, err
	}

	phase := run.Status.Phase
	if phase == "" {
		phase = mongodbv1alpha1.RunPhasePending
	}

	switch phase {
	case mongodbv1alpha1.RunPhasePending:
		return r.handlePending(ctx, &run, &target)
	case mongodbv1alpha1.RunPhaseQuiescing:
		return r.handleQuiescing(ctx, &run, &target)
	case mongodbv1alpha1.RunPhaseQuiesced:
		return r.transition(ctx, &run, mongodbv1alpha1.RunPhaseRunning, nil)
	case mongodbv1alpha1.RunPhaseRunning:
		return r.runStep(ctx, &run, &target, "up", run.Spec.Steps.Up.Args,
			mongodbv1alpha1.RunPhaseVerifying, mongodbv1alpha1.RunPhaseFailed, mongodbv1alpha1.FailureReasonUpJobFailed)
	case mongodbv1alpha1.RunPhaseVerifying:
		return r.handleVerifying(ctx, &run, &target)
	case mongodbv1alpha1.RunPhaseSucceeded:
		return r.handleClear(ctx, &run, &target, mongodbv1alpha1.RunPhaseReadyToResume, true)
	case mongodbv1alpha1.RunPhaseFailed:
		return r.handleFailed(ctx, &run, &target)
	case mongodbv1alpha1.RunPhaseRollingBack:
		return r.runStep(ctx, &run, &target, "down", run.Spec.Steps.Down.Args,
			mongodbv1alpha1.RunPhaseRolledBack, mongodbv1alpha1.RunPhaseRollbackFailed, "")
	case mongodbv1alpha1.RunPhaseRolledBack:
		return r.handleClear(ctx, &run, &target, mongodbv1alpha1.RunPhaseRolledBack, true)
	default:
		// ReadyToResume and RollbackFailed are terminal. Nothing more to do.
		return ctrl.Result{}, nil
	}
}

func (r *SchemaMigrationRunReconciler) handlePending(ctx context.Context, run *mongodbv1alpha1.SchemaMigrationRun, target *mongodbv1alpha1.MongoDBTarget) (ctrl.Result, error) {
	dbStatus := matchedDatabaseStatus(target, run.Spec.DatabaseName)
	// Guard: a version already applied is an idempotent no-op. A version
	// requested out of order waits for its predecessor to finish first.
	if run.Spec.Version <= dbStatus.AppliedVersion {
		return r.transition(ctx, run, mongodbv1alpha1.RunPhaseSucceeded, nil)
	}
	if run.Spec.Version > dbStatus.AppliedVersion+1 {
		return ctrl.Result{RequeueAfter: quiescePollInterval}, nil
	}

	locked, err := r.acquireLock(ctx, run, target)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !locked {
		return ctrl.Result{RequeueAfter: quiescePollInterval}, nil
	}

	now := metav1.Now()
	run.Status.StartedAt = &now
	return r.transition(ctx, run, mongodbv1alpha1.RunPhaseQuiescing, nil)
}

// matchedDatabaseStatus looks up one database's lock/version entry on a
// target, returning the zero value if the map or the entry is absent.
func matchedDatabaseStatus(target *mongodbv1alpha1.MongoDBTarget, dbName string) mongodbv1alpha1.MatchedDatabaseStatus {
	if target.Status.MatchedDatabases == nil {
		return mongodbv1alpha1.MatchedDatabaseStatus{}
	}
	return target.Status.MatchedDatabases[dbName]
}

func (r *SchemaMigrationRunReconciler) acquireLock(ctx context.Context, run *mongodbv1alpha1.SchemaMigrationRun, target *mongodbv1alpha1.MongoDBTarget) (bool, error) {
	dbStatus := matchedDatabaseStatus(target, run.Spec.DatabaseName)
	if dbStatus.Phase == mongodbv1alpha1.MongoDBTargetPhaseLocked {
		return dbStatus.ActiveRunRef != nil && dbStatus.ActiveRunRef.Name == run.Name, nil
	}
	now := metav1.Now()
	dbStatus.Phase = mongodbv1alpha1.MongoDBTargetPhaseLocked
	dbStatus.ActiveRunRef = &corev1.LocalObjectReference{Name: run.Name}
	dbStatus.LockAcquiredAt = &now
	if target.Status.MatchedDatabases == nil {
		target.Status.MatchedDatabases = map[string]mongodbv1alpha1.MatchedDatabaseStatus{}
	}
	target.Status.MatchedDatabases[run.Spec.DatabaseName] = dbStatus
	if err := r.Status().Update(ctx, target); err != nil {
		if apierrors.IsConflict(err) {
			return false, nil // someone else raced us; re-evaluate next reconcile
		}
		return false, err
	}
	return true, nil
}

func (r *SchemaMigrationRunReconciler) releaseLock(ctx context.Context, run *mongodbv1alpha1.SchemaMigrationRun, target *mongodbv1alpha1.MongoDBTarget) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var t mongodbv1alpha1.MongoDBTarget
		if err := r.Get(ctx, types.NamespacedName{Namespace: target.Namespace, Name: target.Name}, &t); err != nil {
			return err
		}
		dbStatus := matchedDatabaseStatus(&t, run.Spec.DatabaseName)
		if dbStatus.ActiveRunRef == nil || dbStatus.ActiveRunRef.Name != run.Name {
			return nil // already released, or held by a different run: leave it alone
		}
		dbStatus.Phase = mongodbv1alpha1.MongoDBTargetPhaseIdle
		dbStatus.ActiveRunRef = nil
		dbStatus.LockAcquiredAt = nil
		if t.Status.MatchedDatabases == nil {
			t.Status.MatchedDatabases = map[string]mongodbv1alpha1.MatchedDatabaseStatus{}
		}
		t.Status.MatchedDatabases[run.Spec.DatabaseName] = dbStatus
		return r.Status().Update(ctx, &t)
	})
}

func (r *SchemaMigrationRunReconciler) handleQuiescing(ctx context.Context, run *mongodbv1alpha1.SchemaMigrationRun, target *mongodbv1alpha1.MongoDBTarget) (ctrl.Result, error) {
	timeout := defaultAckTimeout
	if run.Spec.Quiesce.AckTimeoutSeconds > 0 {
		timeout = time.Duration(run.Spec.Quiesce.AckTimeoutSeconds) * time.Second
	}
	timedOut := run.Status.StartedAt != nil && time.Now().After(run.Status.StartedAt.Time.Add(timeout))

	allAcked := true
	states := map[string]mongodbv1alpha1.BindingQuiesceState{}
	for _, bindingName := range run.Spec.Quiesce.BindingRefs {
		state, err := r.updateBindingDatabaseState(ctx, run.Namespace, bindingName, run.Spec.DatabaseName, quiesceRequestMutator)
		if err != nil {
			return ctrl.Result{}, err
		}
		states[bindingName] = mongodbv1alpha1.BindingQuiesceState{ReadonlyState: string(state)}
		if state == mongodbv1alpha1.ReadonlyStateAckTimeout {
			timedOut = true
		}
		if state != mongodbv1alpha1.ReadonlyStateAcked {
			allAcked = false
		}
	}

	if !reflect.DeepEqual(run.Status.BindingStates, states) {
		run.Status.BindingStates = states
		if err := r.Status().Update(ctx, run); err != nil {
			return ctrl.Result{}, err
		}
	}

	if allAcked {
		return r.transition(ctx, run, mongodbv1alpha1.RunPhaseQuiesced, nil)
	}
	if timedOut {
		reason := mongodbv1alpha1.FailureReasonQuiesceTimeout
		return r.transition(ctx, run, mongodbv1alpha1.RunPhaseFailed, &reason)
	}
	return ctrl.Result{RequeueAfter: quiescePollInterval}, nil
}

// handleClear asks every bound binding to clear its read-only signal for this
// target, waits for confirmation, then (if releaseLock) releases the target's
// lock before moving to nextPhase. With no bindings to clear, this collapses
// to an immediate transition - the same code path, no special case needed.
func (r *SchemaMigrationRunReconciler) handleClear(ctx context.Context, run *mongodbv1alpha1.SchemaMigrationRun, target *mongodbv1alpha1.MongoDBTarget, nextPhase mongodbv1alpha1.SchemaMigrationRunPhase, releaseLock bool) (ctrl.Result, error) {
	// No early-return for "already in nextPhase": the run's phase is set to
	// nextPhase by the same transition that marks this work done, so phase
	// equality can't be used to detect "already converged". Every step below
	// is already idempotent (binding mutators only move forward, releaseLock
	// is a no-op once released, transition no-ops when nothing changed), so
	// it's safe - and cheap - to just let this run again on every reconcile.
	allClear := true
	for _, bindingName := range run.Spec.Quiesce.BindingRefs {
		state, err := r.updateBindingDatabaseState(ctx, run.Namespace, bindingName, run.Spec.DatabaseName, clearRequestMutator)
		if err != nil {
			return ctrl.Result{}, err
		}
		if state != mongodbv1alpha1.ReadonlyStateClear && state != "" {
			allClear = false
		}
	}
	if !allClear {
		return ctrl.Result{RequeueAfter: quiescePollInterval}, nil
	}
	if releaseLock {
		if err := r.releaseLock(ctx, run, target); err != nil {
			return ctrl.Result{}, err
		}
	}
	return r.transition(ctx, run, nextPhase, nil)
}

func (r *SchemaMigrationRunReconciler) handleVerifying(ctx context.Context, run *mongodbv1alpha1.SchemaMigrationRun, target *mongodbv1alpha1.MongoDBTarget) (ctrl.Result, error) {
	// Initial cut: trust the up Job's exit code. A dedicated verify step can be
	// layered in here later without changing any other phase.
	if err := r.updateTargetAppliedVersion(ctx, run, target, run.Spec.Version); err != nil {
		return ctrl.Result{}, err
	}
	run.Status.AppliedVersion = run.Spec.Version
	return r.transition(ctx, run, mongodbv1alpha1.RunPhaseSucceeded, nil)
}

func (r *SchemaMigrationRunReconciler) updateTargetAppliedVersion(ctx context.Context, run *mongodbv1alpha1.SchemaMigrationRun, target *mongodbv1alpha1.MongoDBTarget, version int64) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var t mongodbv1alpha1.MongoDBTarget
		if err := r.Get(ctx, types.NamespacedName{Namespace: target.Namespace, Name: target.Name}, &t); err != nil {
			return err
		}
		dbStatus := matchedDatabaseStatus(&t, run.Spec.DatabaseName)
		if dbStatus.AppliedVersion >= version {
			return nil
		}
		dbStatus.AppliedVersion = version
		if t.Status.MatchedDatabases == nil {
			t.Status.MatchedDatabases = map[string]mongodbv1alpha1.MatchedDatabaseStatus{}
		}
		t.Status.MatchedDatabases[run.Spec.DatabaseName] = dbStatus
		return r.Status().Update(ctx, &t)
	})
}

func (r *SchemaMigrationRunReconciler) handleFailed(ctx context.Context, run *mongodbv1alpha1.SchemaMigrationRun, target *mongodbv1alpha1.MongoDBTarget) (ctrl.Result, error) {
	// The up step never ran: a down step would undo work that nobody did.
	if run.Status.CurrentJobRef == nil {
		return r.handleClear(ctx, run, target, mongodbv1alpha1.RunPhaseRolledBack, true)
	}
	if run.Spec.RollbackPolicy == mongodbv1alpha1.RollbackPolicyManual && !run.Spec.RollbackApproved {
		// Wait for a person to set spec.rollbackApproved. The default watch on
		// this object's own spec/status changes re-triggers us when they do.
		return ctrl.Result{}, nil
	}
	return r.transition(ctx, run, mongodbv1alpha1.RunPhaseRollingBack, nil)
}

// runStep creates (if needed) and watches the Job for one direction, then
// transitions on success or failure. Used for both the up step (Running) and
// the down step (RollingBack) - one direction, one Job, one code path.
func (r *SchemaMigrationRunReconciler) runStep(
	ctx context.Context, run *mongodbv1alpha1.SchemaMigrationRun, target *mongodbv1alpha1.MongoDBTarget,
	direction string, args []string,
	onSuccess, onFailure mongodbv1alpha1.SchemaMigrationRunPhase, failureReason mongodbv1alpha1.FailureReason,
) (ctrl.Result, error) {
	jobName := fmt.Sprintf("%s-%s", run.Name, direction)

	if run.Status.CurrentJobRef == nil || run.Status.CurrentJobRef.Name != jobName {
		err := r.ensureJob(ctx, run, target, jobName, direction, args)
		if err != nil && !apierrors.IsAlreadyExists(err) {
			return ctrl.Result{}, err
		}
		if err == nil {
			r.Recorder.Eventf(run, corev1.EventTypeNormal, "JobCreated", "created Job %s (direction=%s, version=%d, database=%s)", jobName, direction, run.Spec.Version, run.Spec.DatabaseName)
		}
		run.Status.CurrentJobRef = &corev1.LocalObjectReference{Name: jobName}
		if err := r.Status().Update(ctx, run); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: quiescePollInterval}, nil
	}

	var job batchv1.Job
	if err := r.Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: jobName}, &job); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{RequeueAfter: quiescePollInterval}, nil
		}
		return ctrl.Result{}, err
	}

	switch {
	case jobSucceeded(&job):
		return r.transition(ctx, run, onSuccess, nil)
	case jobFailed(&job):
		run.Status.Attempts++
		var reasonPtr *mongodbv1alpha1.FailureReason
		if failureReason != "" {
			reasonPtr = &failureReason
		}
		return r.transition(ctx, run, onFailure, reasonPtr)
	default:
		return ctrl.Result{RequeueAfter: quiescePollInterval}, nil
	}
}

func jobSucceeded(job *batchv1.Job) bool {
	for _, c := range job.Status.Conditions {
		if c.Type == batchv1.JobComplete && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return job.Status.Succeeded > 0
}

func jobFailed(job *batchv1.Job) bool {
	for _, c := range job.Status.Conditions {
		if c.Type == batchv1.JobFailed && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func (r *SchemaMigrationRunReconciler) ensureJob(ctx context.Context, run *mongodbv1alpha1.SchemaMigrationRun, target *mongodbv1alpha1.MongoDBTarget, jobName, direction string, args []string) error {
	var connection mongodbv1alpha1.MongoDBConnection
	if err := r.Get(ctx, types.NamespacedName{Namespace: target.Namespace, Name: target.Spec.ConnectionRef.Name}, &connection); err != nil {
		return err
	}

	backoffLimit := run.Spec.BackoffLimit
	fullArgs := append([]string{
		fmt.Sprintf("--direction=%s", direction),
		fmt.Sprintf("--version=%d", run.Spec.Version),
		fmt.Sprintf("--database=%s", run.Spec.DatabaseName),
	}, args...)

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName,
			Namespace: run.Namespace,
			Labels: map[string]string{
				LabelSchemaMigrationRun: run.Name,
				LabelDirection:          direction,
			},
		},
		Spec: batchv1.JobSpec{
			BackoffLimit: &backoffLimit,
			Template:     migrationPodTemplate(&connection, run.Spec.Image, fullArgs),
		},
	}
	if run.Spec.ActiveDeadlineSeconds > 0 {
		job.Spec.ActiveDeadlineSeconds = &run.Spec.ActiveDeadlineSeconds
	}
	if err := controllerutil.SetControllerReference(run, job, r.Scheme); err != nil {
		return err
	}
	return r.Create(ctx, job)
}

const migrateContainerName = "migrate"

// migrationPodTemplate lays the migration container over the connection's
// JobTemplate. Image and args always come from the migration.
func migrationPodTemplate(connection *mongodbv1alpha1.MongoDBConnection, image string, args []string) corev1.PodTemplateSpec {
	var template corev1.PodTemplateSpec
	if connection.Spec.JobTemplate != nil {
		template = *connection.Spec.JobTemplate.DeepCopy()
	}
	if template.Spec.RestartPolicy == "" {
		template.Spec.RestartPolicy = corev1.RestartPolicyNever
	}
	index := -1
	for i := range template.Spec.Containers {
		if template.Spec.Containers[i].Name == migrateContainerName {
			index = i
		}
	}
	if index < 0 {
		template.Spec.Containers = append(template.Spec.Containers, corev1.Container{Name: migrateContainerName})
		index = len(template.Spec.Containers) - 1
	}
	container := &template.Spec.Containers[index]
	container.Image = image
	container.Args = args
	container.EnvFrom = append(container.EnvFrom, corev1.EnvFromSource{
		SecretRef: &corev1.SecretEnvSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: connection.Spec.ConnectionSecretRef.Name},
		},
	})
	return template
}

// updateBindingDatabaseState applies mutate to the current readonlyState of
// one real database inside one binding's status, retrying on write
// conflicts since the run controller and the binding controller both touch
// this object.
func (r *SchemaMigrationRunReconciler) updateBindingDatabaseState(
	ctx context.Context, namespace, bindingName, databaseName string,
	mutate func(current mongodbv1alpha1.ReadonlyState) mongodbv1alpha1.ReadonlyState,
) (mongodbv1alpha1.ReadonlyState, error) {
	var resulting mongodbv1alpha1.ReadonlyState
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var binding mongodbv1alpha1.MongoDBWorkloadBinding
		if err := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: bindingName}, &binding); err != nil {
			return err
		}
		if binding.Status.PerDatabase == nil {
			binding.Status.PerDatabase = map[string]mongodbv1alpha1.PerDatabaseStatus{}
		}
		current := binding.Status.PerDatabase[databaseName]
		next := mutate(current.ReadonlyState)
		resulting = next
		if next == current.ReadonlyState {
			return nil
		}
		now := metav1.Now()
		current.ReadonlyState = next
		current.LastTransitionTime = &now
		binding.Status.PerDatabase[databaseName] = current
		return r.Status().Update(ctx, &binding)
	})
	return resulting, err
}

func quiesceRequestMutator(current mongodbv1alpha1.ReadonlyState) mongodbv1alpha1.ReadonlyState {
	if current == "" || current == mongodbv1alpha1.ReadonlyStateClear {
		return mongodbv1alpha1.ReadonlyStateSignalSent
	}
	return current
}

func clearRequestMutator(current mongodbv1alpha1.ReadonlyState) mongodbv1alpha1.ReadonlyState {
	switch current {
	case mongodbv1alpha1.ReadonlyStateSignalSent, mongodbv1alpha1.ReadonlyStateAcked, mongodbv1alpha1.ReadonlyStateAckTimeout:
		return mongodbv1alpha1.ReadonlyStateClearSignalSent
	}
	return current
}

// transition is the single place every phase change in the state machine
// passes through, which makes it the natural place to emit the audit trail:
// one Event per real phase change, visible via `kubectl get events` and
// `kubectl describe schemamigrationrun`, independent of whatever log level
// the operator happens to be running at.
func (r *SchemaMigrationRunReconciler) transition(ctx context.Context, run *mongodbv1alpha1.SchemaMigrationRun, phase mongodbv1alpha1.SchemaMigrationRunPhase, reason *mongodbv1alpha1.FailureReason) (ctrl.Result, error) {
	fromPhase := run.Status.Phase
	phaseChanged := fromPhase != phase
	changed := phaseChanged
	run.Status.Phase = phase
	if reason != nil && run.Status.FailureReason != *reason {
		run.Status.FailureReason = *reason
		changed = true
	}
	if (phase == mongodbv1alpha1.RunPhaseSucceeded || phase == mongodbv1alpha1.RunPhaseRolledBack) && run.Status.CompletedAt == nil {
		now := metav1.Now()
		run.Status.CompletedAt = &now
		changed = true
	}
	notQuiescing := phase != mongodbv1alpha1.RunPhasePending && phase != mongodbv1alpha1.RunPhaseQuiescing
	if setCondition(&run.Status.Conditions, "Quiesced", notQuiescing, "Reconciled", string(phase)) {
		changed = true
	}
	if !changed {
		return ctrl.Result{}, nil
	}
	if err := r.Status().Update(ctx, run); err != nil {
		return ctrl.Result{}, err
	}
	if phaseChanged {
		r.recordPhaseEvent(run, fromPhase, phase, reason)
	}
	return ctrl.Result{}, nil
}

func (r *SchemaMigrationRunReconciler) recordPhaseEvent(run *mongodbv1alpha1.SchemaMigrationRun, from, to mongodbv1alpha1.SchemaMigrationRunPhase, reason *mongodbv1alpha1.FailureReason) {
	eventType := corev1.EventTypeNormal
	switch to {
	case mongodbv1alpha1.RunPhaseFailed, mongodbv1alpha1.RunPhaseRollbackFailed:
		eventType = corev1.EventTypeWarning
	}
	message := fmt.Sprintf("database %s: version %d, %s -> %s", run.Spec.DatabaseName, run.Spec.Version, from, to)
	if reason != nil && *reason != "" {
		message = fmt.Sprintf("%s (%s)", message, *reason)
	}
	r.Recorder.Event(run, eventType, string(to), message)
}

// SetupWithManager wires this reconciler into the manager.
func (r *SchemaMigrationRunReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&mongodbv1alpha1.SchemaMigrationRun{}).
		Owns(&batchv1.Job{}).
		Complete(r)
}
