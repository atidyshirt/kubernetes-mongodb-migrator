package controller

import (
	"context"
	"encoding/json"
	"reflect"
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"

	mongodbv1alpha1 "github.com/jordanp/mongodb-operator/api/v1alpha1"
)

const bindingPollInterval = 3 * time.Second

// ackAnnotationPrefix is patched by the app itself, onto its own Pod, once per
// target: "true" once it has quiesced writes for that target, "false" (or
// absent) once it has resumed. This is the one ack mechanism used for both
// signal channels - simpler to implement and test than giving every workload
// RBAC to patch this binding's status subresource directly.
const ackAnnotationPrefix = "mongodb.example.com/ack-"

// MongoDBWorkloadBindingReconciler runs the two-phase read-only handshake
// described in DESIGN.md section D. The SchemaMigrationRun controller only
// requests a signal or a clear, by writing into status.perDatabase; this
// controller does the real Pod-level work and aggregates the acks.
//
// A binding's TargetRefs name MongoDBTarget objects, each of which may match
// many real databases (see MongoDBTargetStatus.MatchedDatabases). This
// controller resolves that indirection on every reconcile and tracks ack
// state per real database name, not per TargetRef, since that is the
// granularity SchemaMigrationRun actually locks and quiesces at.
type MongoDBWorkloadBindingReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
}

// +kubebuilder:rbac:groups=mongodb.example.com,resources=mongodbworkloadbindings,verbs=get;list;watch
// +kubebuilder:rbac:groups=mongodb.example.com,resources=mongodbworkloadbindings/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=mongodb.example.com,resources=mongodbtargets,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

func (r *MongoDBWorkloadBindingReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	var binding mongodbv1alpha1.MongoDBWorkloadBinding
	if err := r.Get(ctx, req.NamespacedName, &binding); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	selector, err := metav1.LabelSelectorAsSelector(&binding.Spec.WorkloadSelector)
	if err != nil {
		return ctrl.Result{}, err
	}
	var podList corev1.PodList
	if err := r.List(ctx, &podList, client.InNamespace(binding.Namespace), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		return ctrl.Result{}, err
	}
	pods := podList.Items

	databaseNames, err := r.resolveDatabaseNames(ctx, &binding)
	if err != nil {
		return ctrl.Result{}, err
	}

	perDatabase := map[string]mongodbv1alpha1.PerDatabaseStatus{}
	anyPending := false
	for _, dbName := range databaseNames {
		current := binding.Status.PerDatabase[dbName]
		updated, pending := r.reconcileDatabase(&binding, dbName, current, pods)
		perDatabase[dbName] = updated
		if pending {
			anyPending = true
		}
		if updated.ReadonlyState != current.ReadonlyState {
			r.Recorder.Eventf(&binding, corev1.EventTypeNormal, string(updated.ReadonlyState), "database %s: %s -> %s", dbName, current.ReadonlyState, updated.ReadonlyState)
		}
	}

	if binding.Spec.SignalChannel == mongodbv1alpha1.SignalChannelDownwardAPI {
		if err := r.syncDownwardAnnotations(ctx, &binding, pods, perDatabase); err != nil {
			return ctrl.Result{}, err
		}
	}

	changed := int32(len(pods)) != binding.Status.ObservedPodCount || !reflect.DeepEqual(perDatabase, binding.Status.PerDatabase)
	binding.Status.ObservedPodCount = int32(len(pods))
	binding.Status.PerDatabase = perDatabase

	allAcked := len(databaseNames) > 0
	for _, dbName := range databaseNames {
		if perDatabase[dbName].ReadonlyState != mongodbv1alpha1.ReadonlyStateAcked {
			allAcked = false
			break
		}
	}
	if setCondition(&binding.Status.Conditions, "AllAcked", allAcked, "Reconciled", "") {
		changed = true
	}

	if changed {
		if err := r.Status().Update(ctx, &binding); err != nil {
			return ctrl.Result{}, err
		}
	}

	logger.V(1).Info("reconciled MongoDBWorkloadBinding", "pods", len(pods), "databases", len(databaseNames), "allAcked", allAcked)
	if anyPending {
		return ctrl.Result{RequeueAfter: bindingPollInterval}, nil
	}
	return ctrl.Result{}, nil
}

// resolveDatabaseNames expands this binding's TargetRefs through each
// referenced MongoDBTarget's live match set into the real database names
// this binding currently covers.
func (r *MongoDBWorkloadBindingReconciler) resolveDatabaseNames(ctx context.Context, binding *mongodbv1alpha1.MongoDBWorkloadBinding) ([]string, error) {
	seen := map[string]bool{}
	for _, targetRef := range binding.Spec.TargetRefs {
		var target mongodbv1alpha1.MongoDBTarget
		if err := r.Get(ctx, types.NamespacedName{Namespace: binding.Namespace, Name: targetRef.Name}, &target); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return nil, err
		}
		for dbName := range target.Status.MatchedDatabases {
			seen[dbName] = true
		}
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

// reconcileDatabase advances the handshake state for one real database
// against the current set of matched Pods. It returns the updated status and
// whether this database still needs another look soon (a signal or clear is
// in flight).
func (r *MongoDBWorkloadBindingReconciler) reconcileDatabase(
	binding *mongodbv1alpha1.MongoDBWorkloadBinding, targetName string,
	current mongodbv1alpha1.PerDatabaseStatus, pods []corev1.Pod,
) (mongodbv1alpha1.PerDatabaseStatus, bool) {
	// acked = pods whose ack annotation currently reads "true" for this target;
	// pending = the rest. The same split answers both directions: during a
	// signal we wait for pending to empty out, during a clear we wait for
	// acked to empty out (the app toggles the same annotation back to false).
	acked, pending := splitByAck(pods, targetName, true)

	state := current.ReadonlyState
	switch state {
	case mongodbv1alpha1.ReadonlyStateSignalSent, mongodbv1alpha1.ReadonlyStateAcked:
		if len(pods) > 0 && len(pending) == 0 {
			state = mongodbv1alpha1.ReadonlyStateAcked
		} else if len(pending) > 0 {
			// Either freshly signalled, or a new unacked Pod joined a
			// previously-Acked target: re-signal and reset the ack clock.
			if state == mongodbv1alpha1.ReadonlyStateAcked {
				current.LastTransitionTime = nil
			}
			state = mongodbv1alpha1.ReadonlyStateSignalSent
		}
		ackTimeoutSeconds := binding.Spec.AckTimeoutSeconds
		if ackTimeoutSeconds == 0 {
			ackTimeoutSeconds = int32(defaultAckTimeout / time.Second)
		}
		if state == mongodbv1alpha1.ReadonlyStateSignalSent && current.LastTransitionTime != nil &&
			time.Now().After(current.LastTransitionTime.Time.Add(time.Duration(ackTimeoutSeconds)*time.Second)) {
			state = mongodbv1alpha1.ReadonlyStateAckTimeout
		}
	case mongodbv1alpha1.ReadonlyStateClearSignalSent:
		if len(acked) == 0 {
			state = mongodbv1alpha1.ReadonlyStateClear
		}
	case mongodbv1alpha1.ReadonlyStateAckTimeout, mongodbv1alpha1.ReadonlyStateClear, "":
		// Steady states; nothing to drive here. A request to move out of them
		// comes from the run controller via updateBindingTargetState.
	}

	next := mongodbv1alpha1.PerDatabaseStatus{
		ReadonlyState: state,
		AckedPods:     podNames(acked),
		PendingPods:   podNames(pending),
	}
	if state != current.ReadonlyState || current.LastTransitionTime == nil {
		now := metav1.Now()
		next.LastTransitionTime = &now
	} else {
		next.LastTransitionTime = current.LastTransitionTime
	}

	pendingWork := state == mongodbv1alpha1.ReadonlyStateSignalSent || state == mongodbv1alpha1.ReadonlyStateClearSignalSent
	return next, pendingWork
}

// splitByAck partitions pods by whether their ack annotation for this target
// matches wantAcked. The same annotation (true/false) is used to signal both
// "I am read-only" and, once toggled back, "I have resumed read-write".
func splitByAck(pods []corev1.Pod, targetName string, wantAcked bool) (matching, other []corev1.Pod) {
	key := ackAnnotationPrefix + targetName
	for _, pod := range pods {
		acked := pod.Annotations[key] == "true"
		if acked == wantAcked {
			matching = append(matching, pod)
		} else {
			other = append(other, pod)
		}
	}
	return matching, other
}

func podNames(pods []corev1.Pod) []string {
	names := make([]string, 0, len(pods))
	for _, p := range pods {
		names = append(names, p.Name)
	}
	sort.Strings(names)
	return names
}

// syncDownwardAnnotations keeps each Pod's readonly-targets annotation in
// sync with which databases are currently SignalSent or Acked, for workloads
// using the Downward API fallback channel instead of watching this object.
func (r *MongoDBWorkloadBindingReconciler) syncDownwardAnnotations(
	ctx context.Context, binding *mongodbv1alpha1.MongoDBWorkloadBinding, pods []corev1.Pod, perDatabase map[string]mongodbv1alpha1.PerDatabaseStatus,
) error {
	var readonlyTargets []string
	for name, status := range perDatabase {
		if status.ReadonlyState == mongodbv1alpha1.ReadonlyStateSignalSent || status.ReadonlyState == mongodbv1alpha1.ReadonlyStateAcked {
			readonlyTargets = append(readonlyTargets, name)
		}
	}
	sort.Strings(readonlyTargets)
	payload, err := json.Marshal(readonlyTargets)
	if err != nil {
		return err
	}

	key := binding.Spec.ReadonlyAnnotationKey
	if key == "" {
		key = "mongodb.example.com/readonly-targets"
	}
	desired := string(payload)

	for i := range pods {
		pod := &pods[i]
		if pod.Annotations[key] == desired {
			continue
		}
		patch := client.MergeFrom(pod.DeepCopy())
		if pod.Annotations == nil {
			pod.Annotations = map[string]string{}
		}
		pod.Annotations[key] = desired
		if err := r.Patch(ctx, pod, patch); err != nil {
			return err
		}
	}
	return nil
}

// SetupWithManager wires this reconciler into the manager. It watches Pods
// so an ack (or a new replica joining mid-signal) is picked up promptly, and
// watches MongoDBTarget so a database appearing or disappearing from a
// referenced target's match set is picked up without waiting on a Pod event.
func (r *MongoDBWorkloadBindingReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&mongodbv1alpha1.MongoDBWorkloadBinding{}).
		Watches(
			&corev1.Pod{},
			handler.EnqueueRequestsFromMapFunc(r.bindingsMatchingPod),
		).
		Watches(
			&mongodbv1alpha1.MongoDBTarget{},
			handler.EnqueueRequestsFromMapFunc(r.bindingsReferencingTarget),
		).
		Complete(r)
}

func (r *MongoDBWorkloadBindingReconciler) bindingsReferencingTarget(ctx context.Context, obj client.Object) []ctrl.Request {
	target, ok := obj.(*mongodbv1alpha1.MongoDBTarget)
	if !ok {
		return nil
	}
	var bindings mongodbv1alpha1.MongoDBWorkloadBindingList
	if err := r.List(ctx, &bindings, client.InNamespace(target.Namespace)); err != nil {
		return nil
	}
	var requests []ctrl.Request
	for i := range bindings.Items {
		b := &bindings.Items[i]
		for _, ref := range b.Spec.TargetRefs {
			if ref.Name == target.Name {
				requests = append(requests, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: b.Namespace, Name: b.Name}})
				break
			}
		}
	}
	return requests
}

func (r *MongoDBWorkloadBindingReconciler) bindingsMatchingPod(ctx context.Context, obj client.Object) []ctrl.Request {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return nil
	}
	var bindings mongodbv1alpha1.MongoDBWorkloadBindingList
	if err := r.List(ctx, &bindings, client.InNamespace(pod.Namespace)); err != nil {
		return nil
	}
	var requests []ctrl.Request
	for i := range bindings.Items {
		b := &bindings.Items[i]
		selector, err := metav1.LabelSelectorAsSelector(&b.Spec.WorkloadSelector)
		if err != nil {
			continue
		}
		if selector.Matches(labelsFromMap(pod.Labels)) {
			requests = append(requests, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: b.Namespace, Name: b.Name}})
		}
	}
	return requests
}
