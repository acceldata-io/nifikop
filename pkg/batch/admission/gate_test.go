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

package admission

import (
	"context"
	"fmt"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/konpyutaika/nifikop/api/v1"
)

func newScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to build scheme: %v", err)
	}
	return scheme
}

// newFakeClient mirrors the manager's cache: the state index must exist for the gate's
// List calls to resolve.
func newFakeClient(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	return fake.NewClientBuilder().
		WithScheme(newScheme(t)).
		WithObjects(objects...).
		WithIndex(&v1.NifiBatchJob{}, StateIndexKey, func(o client.Object) []string {
			batchJob, ok := o.(*v1.NifiBatchJob)
			if !ok || batchJob.Status.State == "" {
				return nil
			}
			return []string{string(batchJob.Status.State)}
		}).
		Build()
}

func run(name, flowKey string, state v1.BatchJobState) *v1.NifiBatchJob {
	return &v1.NifiBatchJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "nifi",
			UID:       types.UID(name),
			Labels:    map[string]string{v1.BatchFlowKeyLabel: flowKey},
		},
		Spec:   v1.NifiBatchJobSpec{Flow: v1.BatchFlowSource{FlowId: flowKey}},
		Status: v1.NifiBatchJobStatus{State: state},
	}
}

func TestGateAdmitsBelowGlobalCap(t *testing.T) {
	c := newFakeClient(t, run("r1", "flow-a", v1.BatchJobStateRunning))
	gate := NewGate(3)

	candidate := run("candidate", "flow-a", v1.BatchJobStatePending)
	decision, err := gate.TryAdmit(context.Background(), c, candidate)
	if err != nil {
		t.Fatalf("TryAdmit returned an error: %v", err)
	}
	if !decision.Admitted {
		t.Fatalf("expected admission below the cap, got %q", decision.Reason)
	}
}

func TestGateRefusesAtGlobalCap(t *testing.T) {
	c := newFakeClient(t,
		run("r1", "flow-a", v1.BatchJobStateRunning),
		run("r2", "flow-b", v1.BatchJobStateRunning),
	)
	gate := NewGate(2)

	decision, err := gate.TryAdmit(context.Background(), c, run("candidate", "flow-a", v1.BatchJobStatePending))
	if err != nil {
		t.Fatalf("TryAdmit returned an error: %v", err)
	}
	if decision.Admitted {
		t.Fatal("expected the global cap to hold the run back")
	}
}

func TestGateRefusesAtPerFlowCap(t *testing.T) {
	c := newFakeClient(t,
		run("r1", "flow-a", v1.BatchJobStateRunning),
		run("r2", "flow-a", v1.BatchJobStateRunning),
		run("r3", "flow-b", v1.BatchJobStateRunning),
	)
	gate := NewGate(100) // global cap is not the constraint here

	candidate := run("candidate", "flow-a", v1.BatchJobStatePending)
	perFlow := int32(2)
	candidate.Spec.RunPolicy.MaxConcurrentRuns = &perFlow

	decision, err := gate.TryAdmit(context.Background(), c, candidate)
	if err != nil {
		t.Fatalf("TryAdmit returned an error: %v", err)
	}
	if decision.Admitted {
		t.Fatal("expected the per-flow cap to hold the run back")
	}

	// A different flow is unaffected by flow-a's saturation.
	other := run("other", "flow-b", v1.BatchJobStatePending)
	other.Spec.RunPolicy.MaxConcurrentRuns = &perFlow
	if decision, err = gate.TryAdmit(context.Background(), c, other); err != nil || !decision.Admitted {
		t.Fatalf("expected a different flow to be admitted, got admitted=%v reason=%q err=%v",
			decision.Admitted, decision.Reason, err)
	}
}

// The informer cache lags behind writes. Without local reservations, a burst of reconciles
// would all read the same stale count and every one of them would be admitted, blowing
// straight through the cap.
func TestGateReservationsCoverCacheLag(t *testing.T) {
	c := newFakeClient(t)
	gate := NewGate(2)

	// Nothing is Running in the cache, yet only two admissions may succeed.
	admitted := 0
	for i := 0; i < 5; i++ {
		candidate := run(fmt.Sprintf("candidate-%d", i), "flow-a", v1.BatchJobStatePending)
		decision, err := gate.TryAdmit(context.Background(), c, candidate)
		if err != nil {
			t.Fatalf("TryAdmit returned an error: %v", err)
		}
		if decision.Admitted {
			admitted++
		}
	}
	if admitted != 2 {
		t.Fatalf("admitted %d runs against a cap of 2", admitted)
	}
	if gate.InFlight() != 2 {
		t.Fatalf("InFlight = %d, want 2", gate.InFlight())
	}
}

// creationTimestamp has one-second granularity, so a burst of runs submitted together all
// carry the same stamp. Ordering on it alone made every queue position report 0 and left
// admission to whichever reconcile arrived first.
func TestQueuePositionDistinguishesRunsCreatedInTheSameSecond(t *testing.T) {
	sameInstant := metav1.Now()
	queued := make([]client.Object, 0, 4)
	for _, name := range []string{"aaa", "bbb", "ccc", "ddd"} {
		run := run(name, "flow-a", v1.BatchJobStateQueued)
		run.CreationTimestamp = sameInstant
		queued = append(queued, run)
	}
	c := newFakeClient(t, queued...)
	gate := NewGate(0)

	positions := map[string]int32{}
	for _, obj := range queued {
		batchJob := obj.(*v1.NifiBatchJob)
		position, err := gate.queuePosition(context.Background(), c, batchJob, "flow-a")
		if err != nil {
			t.Fatalf("queuePosition returned an error: %v", err)
		}
		positions[batchJob.Name] = position
	}

	seen := map[int32]string{}
	for name, position := range positions {
		if other, clash := seen[position]; clash {
			t.Fatalf("%s and %s both report queue position %d; ordering is not total",
				name, other, position)
		}
		seen[position] = name
	}
	if len(seen) != 4 {
		t.Fatalf("expected 4 distinct queue positions, got %v", positions)
	}
}

// The case that actually matters: a burst submitted inside one second, where every
// creationTimestamp ties. Ordering must come from the enqueue annotation, not the UID.
func TestAdmissionIsFifoWithinASameSecondBurst(t *testing.T) {
	sameInstant := metav1.Now()
	base := sameInstant.Time

	// UID order is deliberately the REVERSE of enqueue order, so a UID-based tiebreak fails.
	runs := make([]client.Object, 0, 4)
	for i, name := range []string{"zzz", "yyy", "xxx", "www"} {
		batchJob := run(name, "flow-a", v1.BatchJobStateQueued)
		batchJob.CreationTimestamp = sameInstant
		batchJob.Annotations = map[string]string{
			v1.BatchEnqueuedAtAnnotation: base.Add(time.Duration(i) * time.Millisecond).Format(time.RFC3339Nano),
		}
		runs = append(runs, batchJob)
	}
	c := newFakeClient(t, runs...)
	gate := NewGate(1)

	// The first-enqueued run is "zzz" but it sorts LAST by UID.
	first := runs[0].(*v1.NifiBatchJob)
	last := runs[3].(*v1.NifiBatchJob)

	decision, err := gate.TryAdmit(context.Background(), c, last)
	if err != nil {
		t.Fatalf("TryAdmit returned an error: %v", err)
	}
	if decision.Admitted {
		t.Fatal("the last-enqueued run was admitted ahead of three earlier ones")
	}
	if decision.QueuePosition != 3 {
		t.Errorf("QueuePosition = %d, want 3", decision.QueuePosition)
	}

	if decision, err = gate.TryAdmit(context.Background(), c, first); err != nil {
		t.Fatalf("TryAdmit returned an error: %v", err)
	}
	if !decision.Admitted {
		t.Fatalf("the first-enqueued run was refused: %s", decision.Reason)
	}
}

// With capacity for one more run and several queued, the oldest must win. Otherwise a run can
// be overtaken indefinitely under sustained load.
func TestAdmissionIsFifoWithinAFlow(t *testing.T) {
	older := run("older", "flow-a", v1.BatchJobStateQueued)
	older.CreationTimestamp = metav1.NewTime(older.CreationTimestamp.Add(-time.Hour))
	newer := run("newer", "flow-a", v1.BatchJobStateQueued)

	c := newFakeClient(t, older, newer)
	gate := NewGate(1)

	decision, err := gate.TryAdmit(context.Background(), c, newer)
	if err != nil {
		t.Fatalf("TryAdmit returned an error: %v", err)
	}
	if decision.Admitted {
		t.Fatal("the newer run jumped ahead of an older queued run")
	}
	if decision.QueuePosition != 1 {
		t.Errorf("QueuePosition = %d, want 1", decision.QueuePosition)
	}

	if decision, err = gate.TryAdmit(context.Background(), c, older); err != nil {
		t.Fatalf("TryAdmit returned an error: %v", err)
	}
	if !decision.Admitted {
		t.Fatalf("the oldest queued run was refused: %s", decision.Reason)
	}
}

// Fairness ordering must not apply when nothing constrains capacity, or an unconstrained
// workload would serialize itself behind its own queue.
func TestNoFairnessOrderingWhenUncapped(t *testing.T) {
	older := run("older", "flow-a", v1.BatchJobStateQueued)
	older.CreationTimestamp = metav1.NewTime(older.CreationTimestamp.Add(-time.Hour))
	c := newFakeClient(t, older)
	gate := NewGate(0) // no global cap, and no per-flow cap set on the candidate

	decision, err := gate.TryAdmit(context.Background(), c, run("newer", "flow-a", v1.BatchJobStatePending))
	if err != nil {
		t.Fatalf("TryAdmit returned an error: %v", err)
	}
	if !decision.Admitted {
		t.Fatalf("uncapped run was refused: %s", decision.Reason)
	}
}

func TestGateReleaseFreesCapacity(t *testing.T) {
	c := newFakeClient(t)
	gate := NewGate(1)

	first := run("first", "flow-a", v1.BatchJobStatePending)
	if decision, _ := gate.TryAdmit(context.Background(), c, first); !decision.Admitted {
		t.Fatal("expected the first run to be admitted")
	}

	second := run("second", "flow-a", v1.BatchJobStatePending)
	if decision, _ := gate.TryAdmit(context.Background(), c, second); decision.Admitted {
		t.Fatal("expected the second run to be held back")
	}

	gate.Release(first.UID)

	if decision, _ := gate.TryAdmit(context.Background(), c, second); !decision.Admitted {
		t.Fatal("expected capacity to free up after Release")
	}
}

// Re-admitting a run that already holds a slot must be idempotent, or a requeue after a
// transient error would deadlock the run against its own reservation.
func TestGateReadmissionIsIdempotent(t *testing.T) {
	c := newFakeClient(t)
	gate := NewGate(1)

	candidate := run("candidate", "flow-a", v1.BatchJobStatePending)
	for i := 0; i < 3; i++ {
		decision, err := gate.TryAdmit(context.Background(), c, candidate)
		if err != nil {
			t.Fatalf("TryAdmit returned an error: %v", err)
		}
		if !decision.Admitted {
			t.Fatalf("re-admission %d was refused: %s", i, decision.Reason)
		}
	}
	if gate.InFlight() != 1 {
		t.Fatalf("InFlight = %d, want 1 reservation for a single run", gate.InFlight())
	}
}
