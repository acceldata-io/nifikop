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

package v1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// BatchJobLabel references the NifiBatchJob a Job/ConfigMap belongs to.
	BatchJobLabel = "nifi.konpyutaika.com/batch-job"
	// BatchFlowKeyLabel carries the flow identity (bucketId.flowId) used for per-flow
	// concurrency accounting. It is a label so the admission gate can count running
	// runs with a server-side selector instead of listing everything.
	BatchFlowKeyLabel = "nifi.konpyutaika.com/batch-flow-key"
	// BatchScheduleLabel references the scheduling NifiBatchJob that created this run.
	BatchScheduleLabel = "nifi.konpyutaika.com/batch-schedule"
	// BatchManagedByLabel marks every object the batch controller owns, so the manager
	// cache can be narrowed to just those objects.
	BatchManagedByLabel = "nifi.konpyutaika.com/managed-by"
	// BatchManagedByValue is the value of BatchManagedByLabel.
	BatchManagedByValue = "nifibatchjob-controller"
	// BatchEnqueuedAtAnnotation records, with sub-second precision, when the controller first
	// observed a run. It exists because creationTimestamp is serialized at whole-second
	// granularity: a burst of runs submitted together all carry an identical stamp, leaving
	// admission order to an arbitrary tiebreak. This annotation gives queued runs a meaningful
	// order. It reflects first-observation, not submission, so it is an approximation of
	// arrival order rather than a guarantee of it.
	BatchEnqueuedAtAnnotation = "nifi.konpyutaika.com/enqueued-at"

	// DefaultBatchEngineImage is used when spec.engine.image is empty.
	//
	// This MUST be a NiFi 1.x image. The Stateless engine (nifi-stateless-bootstrap, the
	// stateless NARs, and the `nifi.sh stateless` subcommand) ships inside the apache/nifi
	// convenience image for 1.x only. The 2.x image contains just nifi-stateless-api -- an
	// interface with no engine behind it -- and `nifi.sh` has no stateless subcommand, so a
	// 2.x-based runner fails at start-up. The nifi-stateless-assembly module still exists in
	// the 2.x source tree, but it is neither built into the image nor published to the Apache
	// distribution site; using 2.x means building that assembly yourself.
	DefaultBatchEngineImage = "apache/nifi:1.28.1"
	// DefaultBatchBackoffLimit is the number of retries before a run is marked Failed.
	DefaultBatchBackoffLimit int32 = 2
	// DefaultBatchActiveDeadlineSeconds caps the wall-clock duration of a single run.
	DefaultBatchActiveDeadlineSeconds int64 = 7200
	// DefaultBatchTTLSecondsAfterFinished controls how long the underlying Job lingers.
	// Leaving finished Jobs around is the fastest way to bloat etcd at batch volumes.
	DefaultBatchTTLSecondsAfterFinished int32 = 3600
	// DefaultSuccessfulRunsHistoryLimit bounds retained successful child runs.
	DefaultSuccessfulRunsHistoryLimit int32 = 3
	// DefaultFailedRunsHistoryLimit bounds retained failed child runs.
	DefaultFailedRunsHistoryLimit int32 = 5

	// BatchFlowPropertiesFileName is the dataflow configuration file rendered by the operator.
	BatchFlowPropertiesFileName = "flow.properties"
	// BatchPodTemplateVersionAnnotation records the resourceVersion of the ConfigMap the pod
	// template was read from, so it is possible to tell after the fact which revision of a
	// template a given run actually used.
	BatchPodTemplateVersionAnnotation = "nifi.konpyutaika.com/pod-template-version"

	// BatchSensitiveParamEnvPrefix prefixes env vars holding sensitive parameter values.
	// The runner entrypoint expands these into the dataflow configuration at start-up so
	// secret material never lands in a ConfigMap.
	BatchSensitiveParamEnvPrefix = "NIFI_PARAM_"
)

// NifiBatchJobSpec defines the desired state of NifiBatchJob.
//
// A NifiBatchJob is one of two things depending on whether spec.schedule is set:
//   - schedule == nil: a single run. The controller creates one batch/v1 Job that executes
//     the referenced dataflow with the Stateless NiFi engine and exits.
//   - schedule != nil: a scheduler. The controller creates child NifiBatchJob runs on the
//     cron schedule and never creates a Job itself.
//
// +kubebuilder:validation:XValidation:rule="!(has(self.podConfig) && has(self.podTemplateRef))",message="podConfig and podTemplateRef are mutually exclusive; use one or the other"
type NifiBatchJobSpec struct {
	// clusterRef optionally references a NifiCluster used to resolve registry connection
	// details and TLS material. It is deliberately NOT a readiness gate: batch runs do not
	// depend on the referenced cluster being up, so an authoring cluster outage cannot stall
	// the batch plane.
	// +optional
	ClusterRef *ClusterReference `json:"clusterRef,omitempty"`
	// flow identifies the versioned dataflow to execute.
	Flow BatchFlowSource `json:"flow"`
	// parameters are passed to the dataflow's parameter contexts.
	// +optional
	Parameters []BatchParameter `json:"parameters,omitempty"`
	// engine configures the Stateless NiFi runtime.
	// +optional
	Engine BatchEngineConfig `json:"engine,omitempty"`
	// runPolicy controls retries, deadlines and per-flow concurrency.
	// +optional
	RunPolicy BatchRunPolicy `json:"runPolicy,omitempty"`
	// podConfig customizes the pod the run executes in using a fixed set of fields.
	// Mutually exclusive with podTemplateRef.
	// +optional
	PodConfig *BatchPodConfig `json:"podConfig,omitempty"`
	// podTemplateRef reads a full corev1.PodTemplateSpec (YAML or JSON) from a ConfigMap key
	// and uses it as the base pod for the run. Use this when podConfig's fixed field set is
	// not enough -- init containers, sidecars, topology spread, DNS config, runtime classes,
	// and anything else a PodSpec allows.
	//
	// The template is a BASE, not the final pod. The controller still owns everything the
	// runner contract depends on and will override it: restartPolicy, the runner container's
	// image and NIFI_BATCH_* environment, and the volumes and mounts carrying the dataflow
	// configuration, working directory and content repository. Everything else passes through
	// untouched.
	//
	// To customize the runner container itself (resources, securityContext, probes), declare a
	// container named "nifi-stateless" in the template; the controller overlays onto it rather
	// than adding a second container. Any other containers become sidecars.
	//
	// The template is read when the run's Job is created and never re-read, so editing the
	// ConfigMap affects future runs only. The resolved ConfigMap resourceVersion is recorded on
	// the created Job for auditability.
	//
	// Mutually exclusive with podConfig.
	// +optional
	PodTemplateRef *ConfigmapReference `json:"podTemplateRef,omitempty"`
	// schedule turns this resource into a recurring scheduler. When set, this resource
	// creates child NifiBatchJob runs and never executes a dataflow itself.
	// +optional
	Schedule *BatchSchedule `json:"schedule,omitempty"`
}

// BatchFlowSource identifies where the dataflow definition comes from. Exactly one of the
// three source families must be set: a NiFi Registry coordinate, a URL, or a ConfigMap.
type BatchFlowSource struct {
	// registryClientRef resolves the registry base URL from an existing NifiRegistryClient.
	// Mutually exclusive with registryUrl.
	// +optional
	RegistryClientRef *RegistryClientReference `json:"registryClientRef,omitempty"`
	// registryUrl is the NiFi Registry base URL, used when registryClientRef is not set.
	// +optional
	RegistryUrl string `json:"registryUrl,omitempty"`
	// bucketId is the UUID of the registry bucket holding the flow.
	// +optional
	BucketId string `json:"bucketId,omitempty"`
	// flowId is the UUID of the flow to run.
	// +optional
	FlowId string `json:"flowId,omitempty"`
	// flowVersion pins the flow version. Always pin it for production: resolving "latest"
	// at run time means a registry commit silently changes what every queued run does.
	// +optional
	FlowVersion *int32 `json:"flowVersion,omitempty"`
	// snapshotUrl serves the flow definition JSON over HTTP instead of using a registry.
	// +optional
	SnapshotUrl string `json:"snapshotUrl,omitempty"`
	// snapshotConfigmapRef reads the flow definition JSON from a ConfigMap key.
	// +optional
	SnapshotConfigmapRef *ConfigmapReference `json:"snapshotConfigmapRef,omitempty"`
}

// FlowKey returns a stable identity for the dataflow, used for per-flow concurrency
// accounting and as a label value. It is safe to use as a Kubernetes label value.
func (f *BatchFlowSource) FlowKey() string {
	switch {
	case f.FlowId != "":
		return f.FlowId
	case f.SnapshotConfigmapRef != nil:
		return "cm-" + f.SnapshotConfigmapRef.Name
	default:
		return "url"
	}
}

// BatchParameter is a single value supplied to a dataflow parameter context.
type BatchParameter struct {
	// name of the parameter.
	Name string `json:"name"`
	// context is the parameter context name. Defaults to the flow's root parameter context.
	// +optional
	Context string `json:"context,omitempty"`
	// value is an inline, non-sensitive value. It is rendered into a ConfigMap.
	// +optional
	Value string `json:"value,omitempty"`
	// valueFrom sources a sensitive value from a Secret or ConfigMap key. The value is
	// injected into the run pod as an environment variable and expanded by the runner at
	// start-up, so it is never written to a ConfigMap by the operator.
	// +optional
	ValueFrom *corev1.EnvVarSource `json:"valueFrom,omitempty"`
}

// IsSensitive reports whether the parameter value is sourced indirectly.
func (p *BatchParameter) IsSensitive() bool {
	return p.ValueFrom != nil
}

// BatchEngineConfig configures the Stateless NiFi runtime for a run.
type BatchEngineConfig struct {
	// image is the Stateless NiFi runner image. Must honor the runner contract documented
	// in docker/nifi-stateless-runner. Defaults to DefaultBatchEngineImage.
	// +optional
	Image string `json:"image,omitempty"`
	// imagePullPolicy for the runner image.
	// +optional
	ImagePullPolicy corev1.PullPolicy `json:"imagePullPolicy,omitempty"`
	// imagePullSecrets for private registries.
	// +optional
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`
	// failurePortNames lists output ports that roll the whole session back when a FlowFile
	// reaches them. A run whose data hits a failure port exits non-zero.
	// +optional
	FailurePortNames []string `json:"failurePortNames,omitempty"`
	// transactionThresholds bound a single dataflow invocation.
	// +optional
	TransactionThresholds *BatchTransactionThresholds `json:"transactionThresholds,omitempty"`
	// contentRepositoryStorage, when set, backs the content repository with an emptyDir of
	// this size instead of keeping FlowFile content in heap. Set it whenever a run can
	// handle more data than fits in memory.
	// +optional
	ContentRepositoryStorage *resource.Quantity `json:"contentRepositoryStorage,omitempty"`
	// sensitivePropsKeySecretRef supplies nifi.stateless.sensitive.props.key. Required when
	// the flow contains encrypted sensitive properties.
	// +optional
	SensitivePropsKeySecretRef *SecretConfigReference `json:"sensitivePropsKeySecretRef,omitempty"`
	// extraProperties are appended verbatim to the dataflow configuration file. Use for
	// reporting tasks, parameter providers and extension clients.
	// +optional
	ExtraProperties map[string]string `json:"extraProperties,omitempty"`
}

// GetImage returns the runner image, defaulted.
func (e *BatchEngineConfig) GetImage() string {
	if e.Image == "" {
		return DefaultBatchEngineImage
	}
	return e.Image
}

// BatchTransactionThresholds bound one dataflow invocation.
type BatchTransactionThresholds struct {
	// flowFiles is the maximum FlowFile count per invocation.
	// +optional
	FlowFiles *int64 `json:"flowFiles,omitempty"`
	// bytes is the maximum data volume per invocation, in NiFi format (e.g. "50 GB").
	// +optional
	Bytes string `json:"bytes,omitempty"`
	// time is the maximum invocation duration, in NiFi format (e.g. "2 hours").
	// +optional
	Time string `json:"time,omitempty"`
}

// BatchRunPolicy controls retry, deadline and concurrency behavior of a run.
type BatchRunPolicy struct {
	// backoffLimit is the number of retries before the run is marked Failed.
	// +optional
	BackoffLimit *int32 `json:"backoffLimit,omitempty"`
	// activeDeadlineSeconds caps the wall-clock duration of the run.
	// +optional
	ActiveDeadlineSeconds *int64 `json:"activeDeadlineSeconds,omitempty"`
	// ttlSecondsAfterFinished controls how long the underlying Job survives completion.
	// +optional
	TTLSecondsAfterFinished *int32 `json:"ttlSecondsAfterFinished,omitempty"`
	// maxConcurrentRuns caps how many runs of this same flow may execute at once. Runs
	// beyond the cap stay Queued. Zero or unset means only the operator-wide cap applies.
	// +optional
	// +kubebuilder:validation:Minimum=0
	MaxConcurrentRuns *int32 `json:"maxConcurrentRuns,omitempty"`
	// nonRetryableExitCodes fail the run immediately instead of consuming retries. The
	// runner contract reserves exit code 3 for configuration errors, which no retry fixes.
	// +optional
	NonRetryableExitCodes []int32 `json:"nonRetryableExitCodes,omitempty"`
}

// GetBackoffLimit returns the retry count, defaulted.
func (p *BatchRunPolicy) GetBackoffLimit() int32 {
	if p.BackoffLimit == nil {
		return DefaultBatchBackoffLimit
	}
	return *p.BackoffLimit
}

// GetActiveDeadlineSeconds returns the run deadline, defaulted.
func (p *BatchRunPolicy) GetActiveDeadlineSeconds() int64 {
	if p.ActiveDeadlineSeconds == nil {
		return DefaultBatchActiveDeadlineSeconds
	}
	return *p.ActiveDeadlineSeconds
}

// GetTTLSecondsAfterFinished returns the Job TTL, defaulted.
func (p *BatchRunPolicy) GetTTLSecondsAfterFinished() int32 {
	if p.TTLSecondsAfterFinished == nil {
		return DefaultBatchTTLSecondsAfterFinished
	}
	return *p.TTLSecondsAfterFinished
}

// GetMaxConcurrentRuns returns the per-flow concurrency cap, 0 meaning unbounded.
func (p *BatchRunPolicy) GetMaxConcurrentRuns() int32 {
	if p.MaxConcurrentRuns == nil {
		return 0
	}
	return *p.MaxConcurrentRuns
}

// GetNonRetryableExitCodes returns exit codes that must not be retried, defaulted to the
// runner contract's configuration-error code.
func (p *BatchRunPolicy) GetNonRetryableExitCodes() []int32 {
	if len(p.NonRetryableExitCodes) == 0 {
		return []int32{3}
	}
	return p.NonRetryableExitCodes
}

// BatchConcurrencyPolicy describes how to treat a firing that overlaps a still-running run.
// +kubebuilder:validation:Enum={"Allow","Forbid","Replace"}
type BatchConcurrencyPolicy string

const (
	// AllowBatchConcurrency lets runs overlap.
	AllowBatchConcurrency BatchConcurrencyPolicy = "Allow"
	// ForbidBatchConcurrency skips a firing while a previous run is still active.
	ForbidBatchConcurrency BatchConcurrencyPolicy = "Forbid"
	// ReplaceBatchConcurrency cancels the active run and starts the new one.
	ReplaceBatchConcurrency BatchConcurrencyPolicy = "Replace"
)

// BatchSchedule turns a NifiBatchJob into a recurring scheduler.
type BatchSchedule struct {
	// cron is a standard 5-field cron expression in Quartz-free syntax, e.g. "0 2 * * *".
	Cron string `json:"cron"`
	// timeZone interprets the cron expression, e.g. "Asia/Kolkata". Defaults to UTC.
	// +optional
	TimeZone *string `json:"timeZone,omitempty"`
	// suspend stops new runs from being created without deleting the schedule.
	// +optional
	Suspend *bool `json:"suspend,omitempty"`
	// concurrencyPolicy decides what happens when a firing overlaps an active run.
	// +optional
	ConcurrencyPolicy BatchConcurrencyPolicy `json:"concurrencyPolicy,omitempty"`
	// startingDeadlineSeconds bounds how late a missed firing may still start. Runs missed
	// by longer than this are skipped rather than stampeding after an operator outage.
	// +optional
	StartingDeadlineSeconds *int64 `json:"startingDeadlineSeconds,omitempty"`
	// successfulRunsHistoryLimit bounds retained successful child runs.
	// +optional
	SuccessfulRunsHistoryLimit *int32 `json:"successfulRunsHistoryLimit,omitempty"`
	// failedRunsHistoryLimit bounds retained failed child runs.
	// +optional
	FailedRunsHistoryLimit *int32 `json:"failedRunsHistoryLimit,omitempty"`
}

// IsSuspended reports whether new runs are paused.
func (s *BatchSchedule) IsSuspended() bool {
	return s.Suspend != nil && *s.Suspend
}

// GetConcurrencyPolicy returns the overlap policy, defaulted to Forbid. Forbid is the safe
// default for batch: an overrunning job should delay its successor, not double it.
func (s *BatchSchedule) GetConcurrencyPolicy() BatchConcurrencyPolicy {
	if s.ConcurrencyPolicy == "" {
		return ForbidBatchConcurrency
	}
	return s.ConcurrencyPolicy
}

// GetSuccessfulRunsHistoryLimit returns the successful history limit, defaulted.
func (s *BatchSchedule) GetSuccessfulRunsHistoryLimit() int32 {
	if s.SuccessfulRunsHistoryLimit == nil {
		return DefaultSuccessfulRunsHistoryLimit
	}
	return *s.SuccessfulRunsHistoryLimit
}

// GetFailedRunsHistoryLimit returns the failed history limit, defaulted.
func (s *BatchSchedule) GetFailedRunsHistoryLimit() int32 {
	if s.FailedRunsHistoryLimit == nil {
		return DefaultFailedRunsHistoryLimit
	}
	return *s.FailedRunsHistoryLimit
}

// BatchPodConfig customizes the pod a run executes in. It mirrors the subset of NodeConfig
// that is meaningful for a short-lived, single-container batch pod.
type BatchPodConfig struct {
	// serviceAccountName for the run pod.
	// +optional
	ServiceAccountName string `json:"serviceAccountName,omitempty"`
	// resourcesRequirements for the runner container.
	// +optional
	ResourcesRequirements *corev1.ResourceRequirements `json:"resourcesRequirements,omitempty"`
	// nodeSelector constrains where the run pod may be scheduled.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// tolerations for the run pod.
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
	// affinity for the run pod.
	// +optional
	Affinity *corev1.Affinity `json:"affinity,omitempty"`
	// priorityClassName for the run pod.
	// +optional
	PriorityClassName *string `json:"priorityClassName,omitempty"`
	// securityContext for the runner container.
	// +optional
	SecurityContext *corev1.SecurityContext `json:"securityContext,omitempty"`
	// podSecurityContext for the run pod.
	// +optional
	PodSecurityContext *corev1.PodSecurityContext `json:"podSecurityContext,omitempty"`
	// podMetadata adds annotations and labels to the run pod.
	// +optional
	PodMetadata Metadata `json:"podMetadata,omitempty"`
	// externalVolumeConfigs mounts extra volumes into the runner container.
	// +optional
	ExternalVolumeConfigs []VolumeConfig `json:"externalVolumeConfigs,omitempty"`
	// env adds extra environment variables to the runner container.
	// +optional
	Env []corev1.EnvVar `json:"env,omitempty"`
	// javaOptions overrides JVM flags for the run. Short-lived JVMs benefit from reduced
	// JIT tiering; the runner image sets a sensible default when this is empty.
	// +optional
	JavaOptions string `json:"javaOptions,omitempty"`
}

// NifiBatchJobStatus defines the observed state of NifiBatchJob.
type NifiBatchJobStatus struct {
	// state is the current lifecycle state of the run, or Scheduling for a scheduler.
	State BatchJobState `json:"state,omitempty"`
	// jobName is the name of the batch/v1 Job executing this run.
	// +optional
	JobName string `json:"jobName,omitempty"`
	// startTime is when the run was admitted and its Job created.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`
	// completionTime is when the run reached a terminal state.
	// +optional
	CompletionTime *metav1.Time `json:"completionTime,omitempty"`
	// attempts is the number of FAILED pod attempts so far, mirroring the underlying Job's
	// status.failed. The pod currently executing is not counted, so a run on its first
	// attempt reports 0.
	// +optional
	Attempts int32 `json:"attempts,omitempty"`
	// failureReason explains why the run failed.
	// +optional
	FailureReason string `json:"failureReason,omitempty"`
	// queuePosition is a best-effort count of runs of the same flow ahead of this one while
	// it is Queued. It exists so a platform UI can show queue depth. It is serialized even
	// when zero: "next in line" and "not reported" must be distinguishable.
	// +optional
	QueuePosition int32 `json:"queuePosition"`
	// lastScheduleTime is the last time a scheduler fired.
	// +optional
	LastScheduleTime *metav1.Time `json:"lastScheduleTime,omitempty"`
	// nextScheduleTime is when a scheduler will fire next.
	// +optional
	NextScheduleTime *metav1.Time `json:"nextScheduleTime,omitempty"`
	// activeRuns names the child runs a scheduler currently considers active.
	// +optional
	ActiveRuns []string `json:"activeRuns,omitempty"`
	// conditions follows the standard Kubernetes condition contract.
	// +optional
	// +patchMergeKey=type
	// +patchStrategy=merge
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty" patchStrategy:"merge" patchMergeKey:"type"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:storageversion
// +kubebuilder:resource:shortName=nbj
// +kubebuilder:printcolumn:name="State",type=string,JSONPath=`.status.state`
// +kubebuilder:printcolumn:name="Job",type=string,JSONPath=`.status.jobName`,priority=1
// +kubebuilder:printcolumn:name="Started",type=date,JSONPath=`.status.startTime`
// +kubebuilder:printcolumn:name="Completed",type=date,JSONPath=`.status.completionTime`
// +kubebuilder:printcolumn:name="Schedule",type=string,JSONPath=`.spec.schedule.cron`,priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// NifiBatchJob is the Schema for the nifibatchjobs API.
type NifiBatchJob struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   NifiBatchJobSpec   `json:"spec,omitempty"`
	Status NifiBatchJobStatus `json:"status,omitempty"`
}

// IsScheduler reports whether this resource creates child runs rather than executing one.
func (b *NifiBatchJob) IsScheduler() bool {
	return b.Spec.Schedule != nil
}

// IsTerminal reports whether the run has reached a state the controller will not leave.
func (b *NifiBatchJob) IsTerminal() bool {
	return b.Status.State == BatchJobStateSucceeded ||
		b.Status.State == BatchJobStateFailed ||
		b.Status.State == BatchJobStateUnknown
}

// +kubebuilder:object:root=true

// NifiBatchJobList contains a list of NifiBatchJob.
type NifiBatchJobList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NifiBatchJob `json:"items"`
}

func init() {
	SchemeBuilder.Register(&NifiBatchJob{}, &NifiBatchJobList{})
}
