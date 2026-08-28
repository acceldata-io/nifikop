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

package nifibatchjob

import (
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/konpyutaika/nifikop/api/v1"
)

func testBatchJob() *v1.NifiBatchJob {
	version := int32(3)
	return &v1.NifiBatchJob{
		ObjectMeta: metav1.ObjectMeta{Name: "ingest-orders", Namespace: "nifi"},
		Spec: v1.NifiBatchJobSpec{
			Flow: v1.BatchFlowSource{
				BucketId:    "bucket-uuid",
				FlowId:      "flow-uuid",
				FlowVersion: &version,
			},
			Engine: v1.BatchEngineConfig{
				FailurePortNames: []string{"failure"},
			},
			Parameters: []v1.BatchParameter{
				{Name: "run_date", Context: "BatchContext", Value: "2026-08-02"},
				{Name: "db_password", Context: "BatchContext", ValueFrom: &corev1.EnvVarSource{
					SecretKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: "creds"},
						Key:                  "password",
					},
				}},
				{Name: "partition", Value: "7"},
			},
		},
	}
}

// The operator must never copy a sourced parameter value into a ConfigMap. A ConfigMap is
// readable by anyone with namespace read access, so a regression here silently turns every
// batch job into a credential leak.
func TestConfigMapNeverContainsSensitiveValues(t *testing.T) {
	batchJob := testBatchJob()
	configMap := ConfigMap(batchJob, "https://registry:18443")

	properties := configMap.Data[v1.BatchFlowPropertiesFileName]

	if !strings.Contains(properties, "nifi.stateless.parameters.ctx0.db_password=${NIFI_PARAM_1}") {
		t.Errorf("sensitive parameter should render as an env placeholder, got:\n%s", properties)
	}
	for _, data := range configMap.Data {
		if strings.Contains(data, "creds") || strings.Contains(data, "password=password") {
			t.Errorf("ConfigMap leaked secret material:\n%s", data)
		}
	}
}

func TestFlowPropertiesRenderRegistryCoordinate(t *testing.T) {
	configMap := ConfigMap(testBatchJob(), "https://registry:18443")
	properties := configMap.Data[v1.BatchFlowPropertiesFileName]

	for _, want := range []string{
		"nifi.stateless.registry.url=https://registry:18443",
		"nifi.stateless.flow.bucketId=bucket-uuid",
		"nifi.stateless.flow.id=flow-uuid",
		"nifi.stateless.flow.version=3",
		"nifi.stateless.failure.port.names=failure",
		"nifi.stateless.parameters.ctx0=BatchContext",
		"nifi.stateless.parameters.ctx0.run_date=2026-08-02",
	} {
		if !strings.Contains(properties, want) {
			t.Errorf("missing %q in rendered properties:\n%s", want, properties)
		}
	}

	// A context-less parameter cannot be expressed in the context-keyed properties syntax,
	// so it must be handed to the runner as a CLI argument instead.
	cliParams := configMap.Data[cliParamsFileName]
	if !strings.Contains(cliParams, "NIFI_PARAM_2 partition") {
		t.Errorf("context-less parameter missing from CLI params:\n%s", cliParams)
	}
	if strings.Contains(properties, "partition") {
		t.Errorf("context-less parameter should not appear in properties:\n%s", properties)
	}
}

// Rendering must be deterministic. A ConfigMap whose content reshuffles between reconciles
// would rewrite on every pass, which is pure API-server load at batch volumes.
func TestFlowPropertiesAreDeterministic(t *testing.T) {
	batchJob := testBatchJob()
	batchJob.Spec.Engine.ExtraProperties = map[string]string{
		"nifi.stateless.zeta": "1",
		"nifi.stateless.beta": "2",
		"nifi.stateless.alfa": "3",
	}

	first := ConfigMap(batchJob, "https://registry:18443").Data[v1.BatchFlowPropertiesFileName]
	for i := 0; i < 20; i++ {
		if got := ConfigMap(batchJob, "https://registry:18443").Data[v1.BatchFlowPropertiesFileName]; got != first {
			t.Fatalf("rendering is not deterministic:\n%s\n---\n%s", first, got)
		}
	}
}

func TestJobAppliesRunPolicyAndFailurePolicy(t *testing.T) {
	batchJob := testBatchJob()
	backoff := int32(5)
	batchJob.Spec.RunPolicy.BackoffLimit = &backoff

	job := Job(batchJob, nil)

	if *job.Spec.BackoffLimit != 5 {
		t.Errorf("backoffLimit = %d, want 5", *job.Spec.BackoffLimit)
	}
	if *job.Spec.TTLSecondsAfterFinished != v1.DefaultBatchTTLSecondsAfterFinished {
		t.Errorf("ttlSecondsAfterFinished = %d, want default %d",
			*job.Spec.TTLSecondsAfterFinished, v1.DefaultBatchTTLSecondsAfterFinished)
	}
	if job.Spec.Template.Spec.RestartPolicy != corev1.RestartPolicyNever {
		t.Errorf("restartPolicy = %s, want Never", job.Spec.Template.Spec.RestartPolicy)
	}

	// Exit code 3 is the runner's configuration-error signal. Retrying it burns the whole
	// deadline to reach the same result, so the Job must fail immediately instead.
	if job.Spec.PodFailurePolicy == nil || len(job.Spec.PodFailurePolicy.Rules) != 1 {
		t.Fatalf("expected a pod failure policy with one rule, got %+v", job.Spec.PodFailurePolicy)
	}
	values := job.Spec.PodFailurePolicy.Rules[0].OnExitCodes.Values
	if len(values) != 1 || values[0] != 3 {
		t.Errorf("non-retryable exit codes = %v, want [3]", values)
	}
}

func TestJobMountsContentRepositoryOnlyWhenRequested(t *testing.T) {
	batchJob := testBatchJob()
	if hasVolume(Job(batchJob, nil), contentRepoVolumeName) {
		t.Error("content repository volume present without contentRepositoryStorage")
	}

	size := apiQuantity(t, "20Gi")
	batchJob.Spec.Engine.ContentRepositoryStorage = &size
	job := Job(batchJob, nil)
	if !hasVolume(job, contentRepoVolumeName) {
		t.Error("content repository volume missing when contentRepositoryStorage is set")
	}
	if !hasEnv(job, "NIFI_BATCH_CONTENT_REPO_DIR") {
		t.Error("runner not told where the content repository lives")
	}
}

// A ConfigMap-sourced flow renders a file path into the engine configuration. If the
// ConfigMap holding that file is not mounted, the run starts and then dies inside the engine
// with a file-not-found that says nothing about the real mistake.
func TestSnapshotConfigMapIsMountedAtThePathTheConfigPointsTo(t *testing.T) {
	batchJob := testBatchJob()
	batchJob.Spec.Flow = v1.BatchFlowSource{
		SnapshotConfigmapRef: &v1.ConfigmapReference{Name: "my-flow-defs", Data: "orders.json"},
	}

	properties := ConfigMap(batchJob, "").Data[v1.BatchFlowPropertiesFileName]
	if strings.Contains(properties, "nifi.stateless.registry.url") {
		t.Errorf("a ConfigMap-sourced flow must not emit a registry url:\n%s", properties)
	}

	const wantPath = flowSnapshotMountPath + "/orders.json"
	if !strings.Contains(properties, "nifi.stateless.flow.snapshot.file="+wantPath) {
		t.Fatalf("expected snapshot file at %s, got:\n%s", wantPath, properties)
	}

	job := Job(batchJob, nil)

	var mountPath string
	for _, mount := range job.Spec.Template.Spec.Containers[0].VolumeMounts {
		if mount.Name == flowSnapshotVolumeName {
			mountPath = mount.MountPath
		}
	}
	if mountPath == "" {
		t.Fatalf("snapshot ConfigMap is never mounted; volumeMounts=%+v",
			job.Spec.Template.Spec.Containers[0].VolumeMounts)
	}
	if !strings.HasPrefix(wantPath, mountPath+"/") {
		t.Errorf("config points at %s but the volume is mounted at %s", wantPath, mountPath)
	}

	var sourced string
	for _, volume := range job.Spec.Template.Spec.Volumes {
		if volume.Name == flowSnapshotVolumeName && volume.ConfigMap != nil {
			sourced = volume.ConfigMap.Name
		}
	}
	if sourced != "my-flow-defs" {
		t.Errorf("snapshot volume sources ConfigMap %q, want my-flow-defs", sourced)
	}
}

// The snapshot volume must not appear on runs that do not use a ConfigMap source, or every
// run would fail to schedule against a ConfigMap that does not exist.
func TestSnapshotVolumeAbsentForRegistryFlows(t *testing.T) {
	if hasVolume(Job(testBatchJob(), nil), flowSnapshotVolumeName) {
		t.Error("registry-sourced flow should not mount a snapshot ConfigMap")
	}
}

func hasVolume(job *batchv1.Job, name string) bool {
	for _, volume := range job.Spec.Template.Spec.Volumes {
		if volume.Name == name {
			return true
		}
	}
	return false
}

func hasEnv(job *batchv1.Job, name string) bool {
	for _, envVar := range job.Spec.Template.Spec.Containers[0].Env {
		if envVar.Name == name {
			return true
		}
	}
	return false
}

func apiQuantity(t *testing.T, value string) resource.Quantity {
	t.Helper()
	quantity, err := resource.ParseQuantity(value)
	if err != nil {
		t.Fatalf("failed to parse quantity %q: %v", value, err)
	}
	return quantity
}

// --- pod template overlay -------------------------------------------------------------

func basePodTemplate() *corev1.PodTemplateSpec {
	return &corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels:      map[string]string{"team": "data-eng"},
			Annotations: map[string]string{"sidecar.istio.io/inject": "false"},
		},
		Spec: corev1.PodSpec{
			ServiceAccountName: "batch-sa",
			NodeSelector:       map[string]string{"workload": "batch"},
			Tolerations:        []corev1.Toleration{{Key: "batch", Operator: corev1.TolerationOpExists}},
			PriorityClassName:  "batch-low",
			InitContainers:     []corev1.Container{{Name: "warm-cache", Image: "busybox"}},
			Containers:         []corev1.Container{{Name: "log-shipper", Image: "fluent-bit"}},
			Volumes:            []corev1.Volume{{Name: "extra-scratch"}},
			// RestartPolicy the Job controller cannot accept; must be corrected, not rejected.
			RestartPolicy: corev1.RestartPolicyAlways,
		},
	}
}

// Everything the user set that the runner contract does not depend on must survive verbatim.
func TestPodTemplatePassesThroughUserFields(t *testing.T) {
	job := Job(testBatchJob(), basePodTemplate())
	spec := job.Spec.Template.Spec

	if spec.ServiceAccountName != "batch-sa" {
		t.Errorf("serviceAccountName = %q, want batch-sa", spec.ServiceAccountName)
	}
	if spec.NodeSelector["workload"] != "batch" {
		t.Errorf("nodeSelector lost: %v", spec.NodeSelector)
	}
	if len(spec.Tolerations) != 1 || spec.Tolerations[0].Key != "batch" {
		t.Errorf("tolerations lost: %v", spec.Tolerations)
	}
	if spec.PriorityClassName != "batch-low" {
		t.Errorf("priorityClassName = %q, want batch-low", spec.PriorityClassName)
	}
	if len(spec.InitContainers) != 1 || spec.InitContainers[0].Name != "warm-cache" {
		t.Errorf("initContainers lost: %v", spec.InitContainers)
	}
	if job.Spec.Template.Annotations["sidecar.istio.io/inject"] != "false" {
		t.Errorf("pod annotations lost: %v", job.Spec.Template.Annotations)
	}
	if job.Spec.Template.Labels["team"] != "data-eng" {
		t.Errorf("user pod labels lost: %v", job.Spec.Template.Labels)
	}
	// Controller labels must also be present -- the admission gate selects on them.
	if job.Spec.Template.Labels[v1.BatchJobLabel] == "" {
		t.Error("controller labels missing from the pod template")
	}
	if !hasVolume(job, "extra-scratch") {
		t.Error("user volume lost")
	}
}

// restartPolicy: Always is invalid for a Job. Correcting it beats an opaque API rejection.
func TestPodTemplateRestartPolicyIsForcedToNever(t *testing.T) {
	job := Job(testBatchJob(), basePodTemplate())
	if job.Spec.Template.Spec.RestartPolicy != corev1.RestartPolicyNever {
		t.Errorf("restartPolicy = %s, want Never", job.Spec.Template.Spec.RestartPolicy)
	}
}

// A template with no runner container gets one injected, and other containers stay as sidecars.
func TestPodTemplateInjectsRunnerAndKeepsSidecars(t *testing.T) {
	job := Job(testBatchJob(), basePodTemplate())
	names := []string{}
	for _, c := range job.Spec.Template.Spec.Containers {
		names = append(names, c.Name)
	}
	if len(names) != 2 || names[0] != runnerContainerName || names[1] != "log-shipper" {
		t.Fatalf("containers = %v, want [%s log-shipper]", names, runnerContainerName)
	}
	if !hasEnv(job, "NIFI_BATCH_FLOW_TEMPLATE") {
		t.Error("runner contract env missing from the injected container")
	}
}

// Declaring the runner container by name lets a user set resources on it without ending up
// with two runner containers.
func TestPodTemplateOverlaysDeclaredRunnerContainer(t *testing.T) {
	base := basePodTemplate()
	base.Spec.Containers = append(base.Spec.Containers, corev1.Container{
		Name:  runnerContainerName,
		Image: "pinned/runner:custom",
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceMemory: apiQuantity(t, "3Gi")},
		},
		VolumeMounts: []corev1.VolumeMount{{Name: "extra-scratch", MountPath: "/scratch2"}},
		Env:          []corev1.EnvVar{{Name: "MY_VAR", Value: "keep-me"}},
	})

	job := Job(testBatchJob(), base)

	runners := 0
	var runner corev1.Container
	for _, c := range job.Spec.Template.Spec.Containers {
		if c.Name == runnerContainerName {
			runners++
			runner = c
		}
	}
	if runners != 1 {
		t.Fatalf("expected exactly 1 runner container, got %d", runners)
	}
	if got := runner.Resources.Requests.Memory().String(); got != "3Gi" {
		t.Errorf("user resources lost: %s", got)
	}
	// spec.engine.image is unset here, so the template's pin must stand.
	if runner.Image != "pinned/runner:custom" {
		t.Errorf("image = %q, want the template's pin", runner.Image)
	}
	var sawUser, sawContract bool
	for _, e := range runner.Env {
		if e.Name == "MY_VAR" {
			sawUser = true
		}
		if e.Name == "NIFI_BATCH_FLOW_TEMPLATE" {
			sawContract = true
		}
	}
	if !sawUser || !sawContract {
		t.Errorf("env merge wrong: user=%v contract=%v (%v)", sawUser, sawContract, runner.Env)
	}
	if !hasMount(runner, "extra-scratch") || !hasMount(runner, flowConfigVolumeName) {
		t.Errorf("volumeMount merge wrong: %v", runner.VolumeMounts)
	}
}

// A template must not be able to break the runner contract by redefining its inputs.
func TestPodTemplateCannotOverrideContractEnvOrVolumes(t *testing.T) {
	base := basePodTemplate()
	base.Spec.Containers = append(base.Spec.Containers, corev1.Container{
		Name: runnerContainerName,
		Env: []corev1.EnvVar{
			{Name: "NIFI_BATCH_FLOW_TEMPLATE", Value: "/tmp/hijacked"},
			{Name: "NIFI_BATCH_WORK_DIR", Value: "/tmp/hijacked"},
		},
	})
	base.Spec.Volumes = append(base.Spec.Volumes, corev1.Volume{
		Name:         flowConfigVolumeName,
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	})

	job := Job(testBatchJob(), base)

	for _, c := range job.Spec.Template.Spec.Containers {
		if c.Name != runnerContainerName {
			continue
		}
		for _, e := range c.Env {
			if e.Name == "NIFI_BATCH_FLOW_TEMPLATE" && e.Value == "/tmp/hijacked" {
				t.Error("template overrode NIFI_BATCH_FLOW_TEMPLATE; contract is breakable")
			}
			if e.Name == "NIFI_BATCH_WORK_DIR" && e.Value == "/tmp/hijacked" {
				t.Error("template overrode NIFI_BATCH_WORK_DIR; contract is breakable")
			}
		}
	}
	// The flow-config volume must still be the operator's ConfigMap, not the user's emptyDir.
	for _, vol := range job.Spec.Template.Spec.Volumes {
		if vol.Name == flowConfigVolumeName && vol.ConfigMap == nil {
			t.Error("template replaced the flow-config volume; contract is breakable")
		}
	}
	// And no duplicates, which the API server would reject.
	seen := map[string]int{}
	for _, vol := range job.Spec.Template.Spec.Volumes {
		seen[vol.Name]++
	}
	for name, n := range seen {
		if n > 1 {
			t.Errorf("volume %q appears %d times", name, n)
		}
	}
}

func hasMount(c corev1.Container, name string) bool {
	for _, m := range c.VolumeMounts {
		if m.Name == name {
			return true
		}
	}
	return false
}
