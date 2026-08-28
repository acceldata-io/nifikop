/*
Copyright 2024.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	"go.uber.org/zap"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/yaml"

	v1 "github.com/konpyutaika/nifikop/api/v1"
	"github.com/konpyutaika/nifikop/pkg/batch/admission"
	"github.com/konpyutaika/nifikop/pkg/k8sutil"
	"github.com/konpyutaika/nifikop/pkg/resources/nifibatchjob"
	"github.com/konpyutaika/nifikop/pkg/util"
)

// batchJobFinalizer releases the run's admission slot on deletion.
//
// Unlike the other finalizers in this operator, this one never talks to a NiFi cluster or
// any other external system: it mutates in-process state only, so it can always be removed.
// That property is deliberate. A finalizer that can block on an unreachable API is how CRs
// get stuck, and at batch volumes a small stuck rate accumulates fast.
var batchJobFinalizer = fmt.Sprintf("nifibatchjobs.%s/finalizer", v1.GroupVersion.Group)

// errStatusConflict signals that a status write lost an optimistic-concurrency race.
var errStatusConflict = errors.New("nifibatchjob status update conflict")

var (
	// registryClientVersions are the NifiRegistryClient API versions to try, newest first.
	// The CRDs declare conversion strategy None, so each served version is just a differently
	// pruned view of the same stored bytes: reading v1 on a cluster whose storage version is
	// v2alpha1 silently yields an object with no URL at all rather than an error.
	registryClientVersions = []string{"v2alpha1", "v1"}
	// registryURIPaths are where the registry URL has lived across those versions.
	registryURIPaths = [][]string{
		{"spec", "registryClientConfig", "uri"}, // v2alpha1 (NiFiKop >= 1.17)
		{"spec", "uri"},                         // v1 / v1alpha1 (NiFiKop <= 1.16)
	}
)

// NifiBatchJobReconciler reconciles a NifiBatchJob object.
type NifiBatchJobReconciler struct {
	client.Client
	// DirectClient bypasses the informer cache. Status writes retry against it, because
	// retrying a conflict through a stale cache just reproduces the same conflict.
	DirectClient client.Reader
	Log          zap.Logger
	Scheme       *runtime.Scheme
	Recorder     record.EventRecorder
	// RequeueInterval is the base polling interval, in seconds.
	RequeueInterval int
	// RequeueOffset spreads requeues to avoid synchronized reconcile storms.
	RequeueOffset int
	// MaxConcurrentReconciles must be greater than one. Every other controller in this
	// operator runs with the controller-runtime default of a single worker, which is fine
	// for a handful of long-lived clusters but serializes thousands of short-lived runs
	// behind each other.
	MaxConcurrentReconciles int
	// Gate enforces the global and per-flow concurrency caps.
	Gate *admission.Gate
}

// +kubebuilder:rbac:groups=nifi.konpyutaika.com,resources=nifibatchjobs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=nifi.konpyutaika.com,resources=nifibatchjobs/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=nifi.konpyutaika.com,resources=nifibatchjobs/finalizers,verbs=update
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=batch,resources=jobs/status,verbs=get
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;update;patch;delete

// Reconcile drives a NifiBatchJob towards its desired state. A resource carrying a schedule
// creates child runs; every other resource executes exactly one dataflow.
func (r *NifiBatchJobReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	interval := util.GetRequeueInterval(r.RequeueInterval, r.RequeueOffset)

	instance := &v1.NifiBatchJob{}
	if err := r.Client.Get(ctx, req.NamespacedName, instance); err != nil {
		if apierrors.IsNotFound(err) {
			// The object is gone. Any slot it held expires on its own via the gate's
			// reservation TTL, so there is nothing to clean up here.
			return Reconciled()
		}
		return RequeueWithError(r.Log, err.Error(), err)
	}

	if k8sutil.IsMarkedForDeletion(instance.ObjectMeta) {
		return r.finalize(ctx, instance)
	}

	if err := r.ensureMetadata(ctx, instance); err != nil {
		return RequeueWithError(r.Log, "failed to ensure metadata on NifiBatchJob "+instance.Name, err)
	}

	if instance.IsScheduler() {
		return r.reconcileSchedule(ctx, instance, interval)
	}
	return r.reconcileRun(ctx, instance, interval)
}

// reconcileRun executes a single dataflow run.
func (r *NifiBatchJobReconciler) reconcileRun(ctx context.Context, instance *v1.NifiBatchJob,
	interval time.Duration) (reconcile.Result, error) {
	// A finished run is finished. Releasing the slot here rather than only on delete means
	// capacity frees up as soon as work completes, not when the CR is eventually pruned.
	if instance.IsTerminal() {
		r.Gate.Release(instance.UID)
		return Reconciled()
	}

	currentStatus := *instance.Status.DeepCopy()

	job := &batchv1.Job{}
	jobKey := types.NamespacedName{Name: nifibatchjob.JobName(instance), Namespace: instance.Namespace}
	err := r.Client.Get(ctx, jobKey, job)

	switch {
	case err != nil && !apierrors.IsNotFound(err):
		return RequeueWithError(r.Log, "failed to look up Job for NifiBatchJob "+instance.Name, err)

	case apierrors.IsNotFound(err) && instance.Status.JobName != "":
		// The Job existed and is gone while we still believed it was running. Never recreate
		// it: re-executing a batch run is the one outcome a data pipeline cannot tolerate.
		//
		// But "gone" has two very different causes, and calling both Failed is wrong. If the
		// operator was down longer than the Job's TTL, a run that SUCCEEDED has had its Job
		// reaped in the meantime; reporting that as Failed invites a platform to retry it, and
		// the double-execution arrives by the back door. Only disappearance too early for the
		// TTL to explain is genuinely anomalous.
		state, reason, eventReason := r.classifyMissingJob(instance)
		r.setTerminal(instance, state, reason)
		r.Recorder.Event(instance, corev1.EventTypeWarning, eventReason,
			fmt.Sprintf("Job %s is gone; %s. Not re-running.", instance.Status.JobName, reason))
		r.Gate.Release(instance.UID)

	case apierrors.IsNotFound(err):
		// The flow source is resolved only on the path that actually starts a run. Once a Job
		// exists its configuration is fixed, so re-resolving on every poll would add API load
		// for a result that cannot change.
		return r.prepareAndStart(ctx, instance, currentStatus, interval)

	default:
		r.observeJob(instance, job)
	}

	if err := r.updateStatus(ctx, instance, currentStatus); err != nil {
		return r.statusResult(err, instance.Name)
	}

	if instance.IsTerminal() {
		r.Gate.Release(instance.UID)
		return Reconciled()
	}
	return RequeueAfter(interval)
}

// prepareAndStart resolves the flow source, renders its configuration and then asks the
// concurrency gate for a slot.
func (r *NifiBatchJobReconciler) prepareAndStart(ctx context.Context, instance *v1.NifiBatchJob,
	currentStatus v1.NifiBatchJobStatus, interval time.Duration) (reconcile.Result, error) {
	registryURL, err := r.resolveFlowSource(ctx, instance)
	if err != nil {
		// Record the failure in status, not just as an Event. Events expire, and a run whose
		// spec can never resolve would otherwise sit with an empty state forever, invisible to
		// anything driving this API.
		instance.Status.State = v1.BatchJobStatePending
		setCondition(instance, v1.BatchJobConditionAdmitted, metav1.ConditionFalse,
			"FlowResolutionFailed", err.Error())
		if serr := r.updateStatus(ctx, instance, currentStatus); serr != nil {
			return r.statusResult(serr, instance.Name)
		}
		r.Recorder.Event(instance, corev1.EventTypeWarning, "FlowResolutionFailed", err.Error())
		return RequeueWithError(r.Log, "failed to resolve flow source for NifiBatchJob "+instance.Name, err)
	}

	if err := r.ensureConfigMap(ctx, instance, registryURL); err != nil {
		return RequeueWithError(r.Log, "failed to ensure ConfigMap for NifiBatchJob "+instance.Name, err)
	}

	podTemplate, templateVersion, err := r.resolvePodTemplate(ctx, instance)
	if err != nil {
		// Same reasoning as a bad flow source: a template that cannot be parsed will never
		// parse, so record it in status rather than only emitting an Event that expires.
		instance.Status.State = v1.BatchJobStatePending
		setCondition(instance, v1.BatchJobConditionAdmitted, metav1.ConditionFalse,
			"PodTemplateInvalid", err.Error())
		if serr := r.updateStatus(ctx, instance, currentStatus); serr != nil {
			return r.statusResult(serr, instance.Name)
		}
		r.Recorder.Event(instance, corev1.EventTypeWarning, "PodTemplateInvalid", err.Error())
		return RequeueWithError(r.Log, "failed to resolve pod template for NifiBatchJob "+instance.Name, err)
	}

	return r.admitAndStart(ctx, instance, currentStatus, interval, podTemplate, templateVersion)
}

// resolvePodTemplate reads and parses the pod template referenced by spec.podTemplateRef.
// It returns a nil template when no reference is set, in which case spec.podConfig applies.
// The second return value is the ConfigMap's resourceVersion, recorded on the Job so the
// exact template revision a run used can be identified afterwards.
func (r *NifiBatchJobReconciler) resolvePodTemplate(ctx context.Context,
	instance *v1.NifiBatchJob) (*corev1.PodTemplateSpec, string, error) {
	ref := instance.Spec.PodTemplateRef
	if ref == nil {
		return nil, "", nil
	}
	if ref.Data == "" {
		return nil, "", fmt.Errorf("spec.podTemplateRef requires data (the key holding the pod template)")
	}

	namespace := ref.Namespace
	if namespace == "" {
		namespace = instance.Namespace
	}
	key := types.NamespacedName{Name: ref.Name, Namespace: namespace}

	configMap := &corev1.ConfigMap{}
	if err := r.Client.Get(ctx, key, configMap); err != nil {
		return nil, "", fmt.Errorf("failed to read pod template ConfigMap %s: %w", key, err)
	}
	raw, ok := configMap.Data[ref.Data]
	if !ok {
		return nil, "", fmt.Errorf("pod template ConfigMap %s has no key %q", key, ref.Data)
	}

	template := &corev1.PodTemplateSpec{}
	// Strict parsing on purpose. A silently ignored misspelled field is the worst outcome
	// here: the run starts, looks healthy, and quietly lacks the toleration or node selector
	// it was supposed to have.
	if err := yaml.UnmarshalStrict([]byte(raw), template); err != nil {
		return nil, "", fmt.Errorf("pod template in %s key %q is not a valid PodTemplateSpec: %w",
			key, ref.Data, err)
	}
	if len(template.Spec.Containers) == 0 && template.Spec.NodeSelector == nil &&
		template.Spec.ServiceAccountName == "" && len(template.Spec.Tolerations) == 0 {
		// An empty parse usually means the ConfigMap holds a full Pod or a PodTemplate object
		// rather than a bare PodTemplateSpec, and strict decoding of a nested shape yields
		// nothing useful. Say so, instead of launching a pod with no template applied.
		return nil, "", fmt.Errorf("pod template in %s key %q parsed to an empty spec; "+
			"it must be a bare PodTemplateSpec (metadata + spec), not a Pod or PodTemplate object",
			key, ref.Data)
	}

	return template, configMap.ResourceVersion, nil
}

// admitAndStart asks the concurrency gate for a slot and, if granted, creates the Job.
func (r *NifiBatchJobReconciler) admitAndStart(ctx context.Context, instance *v1.NifiBatchJob,
	currentStatus v1.NifiBatchJobStatus, interval time.Duration,
	podTemplate *corev1.PodTemplateSpec, templateVersion string) (reconcile.Result, error) {
	decision, err := r.Gate.TryAdmit(ctx, r.Client, instance)
	if err != nil {
		return RequeueWithError(r.Log, "failed to evaluate admission for NifiBatchJob "+instance.Name, err)
	}

	if !decision.Admitted {
		instance.Status.State = v1.BatchJobStateQueued
		instance.Status.QueuePosition = decision.QueuePosition
		setCondition(instance, v1.BatchJobConditionAdmitted, metav1.ConditionFalse, "ConcurrencyLimit", decision.Reason)
		if err := r.updateStatus(ctx, instance, currentStatus); err != nil {
			return r.statusResult(err, instance.Name)
		}
		r.Log.Debug("NifiBatchJob queued behind concurrency limit",
			zap.String("batchJob", instance.Name),
			zap.String("reason", decision.Reason),
			zap.Int32("queuePosition", decision.QueuePosition))
		return RequeueAfter(interval)
	}

	job := nifibatchjob.Job(instance, podTemplate)
	if templateVersion != "" {
		if job.Annotations == nil {
			job.Annotations = map[string]string{}
		}
		job.Annotations[v1.BatchPodTemplateVersionAnnotation] = templateVersion
	}
	if err := controllerutil.SetControllerReference(instance, job, r.Scheme); err != nil {
		r.Gate.Release(instance.UID)
		return RequeueWithError(r.Log, "failed to set owner reference on Job for "+instance.Name, err)
	}

	if err := r.Client.Create(ctx, job); err != nil && !apierrors.IsAlreadyExists(err) {
		// Hand the slot back so a transient API error does not permanently shrink capacity.
		r.Gate.Release(instance.UID)
		r.Recorder.Event(instance, corev1.EventTypeWarning, "JobCreationFailed", err.Error())
		return RequeueWithError(r.Log, "failed to create Job for NifiBatchJob "+instance.Name, err)
	}

	instance.Status.State = v1.BatchJobStateRunning
	instance.Status.JobName = job.Name
	instance.Status.QueuePosition = 0
	// startTime is deliberately NOT stamped from the operator's own clock here. It is taken
	// from the Job's status on the next reconcile so that it and completionTime come from the
	// same source. Mixing an operator-local timestamp with an API-server one makes
	// completionTime-minus-startTime wrong by whatever the clock skew happens to be.
	setCondition(instance, v1.BatchJobConditionAdmitted, metav1.ConditionTrue, "Admitted", "run admitted and Job created")

	if err := r.updateStatus(ctx, instance, currentStatus); err != nil {
		return r.statusResult(err, instance.Name)
	}

	r.Recorder.Event(instance, corev1.EventTypeNormal, "Started",
		fmt.Sprintf("Started batch run %s", job.Name))
	r.Log.Info("Started NifiBatchJob run",
		zap.String("batchJob", instance.Name), zap.String("job", job.Name))

	return RequeueAfter(interval)
}

// observeJob maps the underlying Job's status onto the run's status.
func (r *NifiBatchJobReconciler) observeJob(instance *v1.NifiBatchJob, job *batchv1.Job) {
	instance.Status.JobName = job.Name
	instance.Status.Attempts = job.Status.Failed
	// Always prefer the Job's own start time. It is stamped by the API server, which is the
	// same clock that stamps completionTime, so the two are comparable.
	if job.Status.StartTime != nil {
		instance.Status.StartTime = job.Status.StartTime
	}

	for i := range job.Status.Conditions {
		cond := &job.Status.Conditions[i]
		if cond.Status != corev1.ConditionTrue {
			continue
		}
		switch cond.Type {
		case batchv1.JobComplete:
			r.setTerminal(instance, v1.BatchJobStateSucceeded, "")
			// Only overwrite with the Job's timestamp when it actually has one, otherwise
			// this would clear the fallback setTerminal just recorded.
			if job.Status.CompletionTime != nil {
				instance.Status.CompletionTime = job.Status.CompletionTime
			}
			r.Recorder.Event(instance, corev1.EventTypeNormal, "Succeeded",
				fmt.Sprintf("Batch run %s completed", job.Name))
			return
		case batchv1.JobFailed:
			reason := cond.Message
			if reason == "" {
				reason = cond.Reason
			}
			r.setTerminal(instance, v1.BatchJobStateFailed, reason)
			r.Recorder.Event(instance, corev1.EventTypeWarning, "Failed",
				fmt.Sprintf("Batch run %s failed: %s", job.Name, reason))
			return
		case batchv1.JobSuspended, batchv1.JobFailureTarget, batchv1.JobSuccessCriteriaMet:
			// Not terminal. JobSuspended only appears if something outside this operator
			// suspends the Job; the *Target/*CriteriaMet conditions are interim signals that
			// the Job controller resolves into JobComplete or JobFailed a moment later.
			continue
		}
	}

	instance.Status.State = v1.BatchJobStateRunning
	// The cache now reports this run as active, so the local reservation is redundant.
	r.Gate.Confirm(instance.UID)
}

// classifyMissingJob decides how to report a run whose Job has vanished.
//
// A finished Job is deleted ttlSecondsAfterFinished after it COMPLETES, and completion is
// never before the start, so a Job cannot have been TTL-reaped until at least that long after
// startTime. Inside that window its absence has no innocent explanation and the run is Failed.
// Beyond it, the outcome is genuinely unknowable and must not be guessed.
func (r *NifiBatchJobReconciler) classifyMissingJob(instance *v1.NifiBatchJob) (v1.BatchJobState, string, string) {
	ttl := time.Duration(instance.Spec.RunPolicy.GetTTLSecondsAfterFinished()) * time.Second

	if instance.Status.StartTime != nil && time.Since(instance.Status.StartTime.Time) >= ttl {
		return v1.BatchJobStateUnknown,
			fmt.Sprintf("it may have completed and been reaped by its %s TTL while the outcome was unobserved, "+
				"so the result is indeterminate and must not be retried automatically", ttl),
			"JobOutcomeUnknown"
	}

	return v1.BatchJobStateFailed,
		"it disappeared before completion was observed and too early for its TTL to explain",
		"JobDisappeared"
}

// setTerminal records a terminal state and stamps the completion time if unset.
func (r *NifiBatchJobReconciler) setTerminal(instance *v1.NifiBatchJob, state v1.BatchJobState, reason string) {
	instance.Status.State = state
	instance.Status.FailureReason = reason
	if instance.Status.CompletionTime == nil {
		now := metav1.Now()
		instance.Status.CompletionTime = &now
	}
	status := metav1.ConditionTrue
	condReason := "RunSucceeded"
	switch state {
	case v1.BatchJobStateFailed:
		condReason = "RunFailed"
	case v1.BatchJobStateUnknown:
		condReason = "RunOutcomeUnknown"
	}
	message := reason
	if message == "" {
		message = "dataflow completed"
	}
	setCondition(instance, v1.BatchJobConditionCompleted, status, condReason, message)
}

// resolveFlowSource validates the flow source and returns the NiFi Registry base URL for a
// run. It returns an empty string for flows sourced from a URL or ConfigMap, which need no
// registry.
func (r *NifiBatchJobReconciler) resolveFlowSource(ctx context.Context, instance *v1.NifiBatchJob) (string, error) {
	flow := &instance.Spec.Flow

	if flow.SnapshotConfigmapRef != nil {
		return "", r.validateSnapshotConfigMap(ctx, instance)
	}
	if flow.SnapshotUrl != "" {
		return "", nil
	}

	if flow.BucketId == "" || flow.FlowId == "" {
		return "", fmt.Errorf("spec.flow requires bucketId and flowId when sourcing from a registry")
	}

	if flow.RegistryUrl != "" {
		return flow.RegistryUrl, nil
	}

	if flow.RegistryClientRef == nil {
		return "", fmt.Errorf("spec.flow requires either registryUrl or registryClientRef")
	}
	return r.registryURLFromClientRef(ctx, instance)
}

// validateSnapshotConfigMap fails fast when a flow definition ConfigMap or its key is
// missing. Without this the run starts, mounts an empty directory, and only fails deep inside
// the engine with a file-not-found that says nothing about the real mistake.
func (r *NifiBatchJobReconciler) validateSnapshotConfigMap(ctx context.Context, instance *v1.NifiBatchJob) error {
	ref := instance.Spec.Flow.SnapshotConfigmapRef
	if ref.Data == "" {
		return fmt.Errorf("spec.flow.snapshotConfigmapRef requires data (the key holding the flow definition)")
	}

	namespace := ref.Namespace
	if namespace == "" {
		namespace = instance.Namespace
	}
	key := types.NamespacedName{Name: ref.Name, Namespace: namespace}

	configMap := &corev1.ConfigMap{}
	if err := r.Client.Get(ctx, key, configMap); err != nil {
		return fmt.Errorf("failed to read flow definition ConfigMap %s: %w", key, err)
	}
	if _, ok := configMap.Data[ref.Data]; !ok {
		if _, binary := configMap.BinaryData[ref.Data]; !binary {
			return fmt.Errorf("flow definition ConfigMap %s has no key %q", key, ref.Data)
		}
	}
	return nil
}

// registryURLFromClientRef reads the registry URL off a NifiRegistryClient.
//
// The lookup is deliberately unstructured. NiFiKop moved this field between API versions: up
// to v1.16 it is spec.uri, and from v1.17 (v2alpha1, which added github/gitlab registry
// types) it is spec.registryClientConfig.uri. Those CRDs declare conversion strategy None, so
// structural-schema pruning silently drops the top-level spec.uri on a newer cluster and a
// typed v1 read returns an empty string with no error. Reading both shapes keeps this working
// across operator versions instead of failing in a way that looks like a misconfiguration.
func (r *NifiBatchJobReconciler) registryURLFromClientRef(ctx context.Context, instance *v1.NifiBatchJob) (string, error) {
	ref := instance.Spec.Flow.RegistryClientRef
	key := types.NamespacedName{
		Name:      ref.Name,
		Namespace: GetRegistryClientRefNamespace(instance.Namespace, *ref),
	}

	// Versions are tried newest-first, and the read goes through the API reader rather than
	// the cache: requesting a version the cluster does not serve must fail fast rather than
	// spin up an informer for a nonexistent kind.
	var lastErr error
	for _, version := range registryClientVersions {
		registryClient := &unstructured.Unstructured{}
		registryClient.SetGroupVersionKind(schema.GroupVersionKind{
			Group:   v1.GroupVersion.Group,
			Version: version,
			Kind:    "NifiRegistryClient",
		})

		if err := r.DirectClient.Get(ctx, key, registryClient); err != nil {
			// An unserved version on an older cluster is expected, not a failure.
			if meta.IsNoMatchError(err) || runtime.IsNotRegisteredError(err) {
				continue
			}
			lastErr = err
			continue
		}

		for _, path := range registryURIPaths {
			if uri, found, err := unstructured.NestedString(registryClient.Object, path...); err == nil && found && uri != "" {
				return uri, nil
			}
		}
	}

	if lastErr != nil {
		return "", fmt.Errorf("failed to read NifiRegistryClient %s: %w", key, lastErr)
	}
	return "", fmt.Errorf(
		"NifiRegistryClient %s exposes no registry URL at spec.registryClientConfig.uri or spec.uri; "+
			"set spec.flow.registryUrl on the NifiBatchJob instead", key)
}

// ensureConfigMap creates or updates the dataflow configuration for a run.
func (r *NifiBatchJobReconciler) ensureConfigMap(ctx context.Context, instance *v1.NifiBatchJob,
	registryURL string) error {
	desired := nifibatchjob.ConfigMap(instance, registryURL)
	if err := controllerutil.SetControllerReference(instance, desired, r.Scheme); err != nil {
		return err
	}

	existing := &corev1.ConfigMap{}
	key := types.NamespacedName{Name: desired.Name, Namespace: desired.Namespace}
	err := r.Client.Get(ctx, key, existing)
	if apierrors.IsNotFound(err) {
		return r.Client.Create(ctx, desired)
	}
	if err != nil {
		return err
	}

	// Only rewrite when the rendered content actually differs; a run's configuration is
	// stable, and needless writes are pure API-server load at batch volumes.
	if reflect.DeepEqual(existing.Data, desired.Data) {
		return nil
	}
	existing.Data = desired.Data
	existing.Labels = desired.Labels
	return r.Client.Update(ctx, existing)
}

// ensureMetadata adds the finalizer, the labels the admission gate selects on, and the
// enqueue timestamp that gives queued runs a meaningful order.
func (r *NifiBatchJobReconciler) ensureMetadata(ctx context.Context, instance *v1.NifiBatchJob) error {
	patch := client.MergeFrom(instance.DeepCopy())
	changed := false

	if !instance.IsScheduler() {
		if !util.StringSliceContains(instance.GetFinalizers(), batchJobFinalizer) {
			instance.SetFinalizers(append(instance.GetFinalizers(), batchJobFinalizer))
			changed = true
		}
		flowKey := instance.Spec.Flow.FlowKey()
		if instance.Labels[v1.BatchFlowKeyLabel] != flowKey {
			if instance.Labels == nil {
				instance.Labels = map[string]string{}
			}
			instance.Labels[v1.BatchFlowKeyLabel] = flowKey
			changed = true
		}
		// Stamped once, on first observation, and never rewritten. creationTimestamp only has
		// whole-second resolution, so without this a burst submitted together has no usable
		// ordering and admission falls back to an arbitrary tiebreak.
		if _, stamped := instance.Annotations[v1.BatchEnqueuedAtAnnotation]; !stamped {
			if instance.Annotations == nil {
				instance.Annotations = map[string]string{}
			}
			instance.Annotations[v1.BatchEnqueuedAtAnnotation] = time.Now().UTC().Format(time.RFC3339Nano)
			changed = true
		}
	}

	if !changed {
		return nil
	}
	return r.Client.Patch(ctx, instance, patch)
}

// finalize releases the admission slot and drops the finalizer. Owned Jobs and ConfigMaps
// are removed by garbage collection via their owner references.
func (r *NifiBatchJobReconciler) finalize(ctx context.Context, instance *v1.NifiBatchJob) (reconcile.Result, error) {
	r.Gate.Release(instance.UID)

	if !util.StringSliceContains(instance.GetFinalizers(), batchJobFinalizer) {
		return Reconciled()
	}

	patch := client.MergeFrom(instance.DeepCopy())
	instance.SetFinalizers(util.StringSliceRemove(instance.GetFinalizers(), batchJobFinalizer))
	if err := r.Client.Patch(ctx, instance, patch); err != nil {
		return RequeueWithError(r.Log, "failed to remove finalizer from NifiBatchJob "+instance.Name, err)
	}
	r.Log.Debug("Removed finalizer for NifiBatchJob", zap.String("batchJob", instance.Name))
	return Reconciled()
}

// updateStatus writes the status subresource when it has actually changed.
// A conflict is reported as errStatusConflict so the caller can requeue quietly.
//
// Conflicts are routine rather than exceptional here: the Owns(Job) watch fires a second
// reconcile the moment a Job is created or changes phase, and that reconcile starts from an
// informer cache that has not yet caught up. They must NOT be logged as errors, and they must
// NOT be resolved by reapplying the status computed this pass on top of a fresh read. That
// status was derived from the very snapshot that lost the race, so reapplying it overwrites
// whatever the winner concluded — reverting conditions, queuePosition, even state. Requeueing
// and recomputing from a fresh read is the only version that is always correct.
func (r *NifiBatchJobReconciler) updateStatus(ctx context.Context, instance *v1.NifiBatchJob,
	currentStatus v1.NifiBatchJobStatus) error {
	if reflect.DeepEqual(instance.Status, currentStatus) {
		return nil
	}

	if err := r.Client.Status().Update(ctx, instance); err != nil {
		if apierrors.IsConflict(err) {
			return errStatusConflict
		}
		return err
	}
	return nil
}

// statusResult turns a status-write failure into a reconcile result. A conflict means another
// reconcile of this object won the race; requeue quietly so the next pass recomputes from a
// fresh read rather than logging an error the operator can do nothing about.
func (r *NifiBatchJobReconciler) statusResult(err error, name string) (reconcile.Result, error) {
	if errors.Is(err, errStatusConflict) {
		r.Log.Debug("status write lost a race, recomputing", zap.String("batchJob", name))
		return Requeue()
	}
	return RequeueWithError(r.Log, "failed to update status for NifiBatchJob "+name, err)
}

// setCondition upserts a condition following the standard Kubernetes contract.
func setCondition(instance *v1.NifiBatchJob, condType string, status metav1.ConditionStatus,
	reason, message string) {
	condition := metav1.Condition{
		Type:               condType,
		Status:             status,
		Reason:             reason,
		Message:            message,
		LastTransitionTime: metav1.Now(),
		ObservedGeneration: instance.Generation,
	}
	for i := range instance.Status.Conditions {
		if instance.Status.Conditions[i].Type != condType {
			continue
		}
		if instance.Status.Conditions[i].Status == status &&
			instance.Status.Conditions[i].Reason == reason &&
			instance.Status.Conditions[i].Message == message {
			return
		}
		if instance.Status.Conditions[i].Status == status {
			condition.LastTransitionTime = instance.Status.Conditions[i].LastTransitionTime
		}
		instance.Status.Conditions[i] = condition
		return
	}
	instance.Status.Conditions = append(instance.Status.Conditions, condition)
}

// SetupWithManager sets up the controller with the Manager.
func (r *NifiBatchJobReconciler) SetupWithManager(mgr ctrl.Manager) error {
	logCtr, err := GetLogConstructor(mgr, &v1.NifiBatchJob{})
	if err != nil {
		return err
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.NifiBatchJob{}).
		WithLogConstructor(logCtr).
		WithOptions(controller.Options{MaxConcurrentReconciles: r.MaxConcurrentReconciles}).
		// Watching owned Jobs is what makes completion detection prompt: a finished run is
		// observed on the Job's status update rather than on the next poll.
		Owns(&batchv1.Job{}).
		Owns(&corev1.ConfigMap{}).
		// Schedulers own their child runs, so a child finishing wakes the parent.
		Owns(&v1.NifiBatchJob{}).
		Complete(r)
}
