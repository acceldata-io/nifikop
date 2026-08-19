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

// Package admission implements the concurrency gate that decides when a NifiBatchJob run
// is allowed to start.
//
// The gate exists because Kubernetes will happily accept ten thousand Jobs and then try to
// schedule them all. At batch volumes that manifests as autoscaler thrash, image-pull
// storms and mass pod evictions. Holding excess runs in a Queued state instead is both
// cheaper and far easier to reason about than recovering from an overloaded cluster.
//
// Correctness note: the gate is process-local. It is only sound when exactly one manager is
// reconciling NifiBatchJobs at a time, which means leader election MUST be enabled when
// running more than one operator replica.
package admission

import (
	"context"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	v1 "github.com/konpyutaika/nifikop/api/v1"
)

// StateIndexKey indexes NifiBatchJob objects by their status state so the gate can count
// active runs with a cache-served List instead of walking every object.
const StateIndexKey = ".status.state"

// defaultReservationTTL bounds how long an unconfirmed reservation occupies a slot. It
// covers the window between creating a Job and the informer cache reflecting the run as
// Running. A stuck reservation self-heals rather than wedging the queue forever.
const defaultReservationTTL = 2 * time.Minute

// Decision is the outcome of an admission attempt.
type Decision struct {
	// Admitted reports whether the run may start now.
	Admitted bool
	// Reason explains a rejection, suitable for a status message or an Event.
	Reason string
	// QueuePosition is a best-effort count of same-flow runs queued ahead of this one.
	QueuePosition int32
}

type reservation struct {
	flowKey string
	at      time.Time
}

// Gate limits how many NifiBatchJob runs execute concurrently, globally and per flow.
type Gate struct {
	mu           sync.Mutex
	globalMax    int
	reservations map[types.UID]reservation
	ttl          time.Duration
	now          func() time.Time
}

// NewGate builds a gate with the given operator-wide cap. A cap of zero or less disables
// the global limit; per-flow limits from each run's spec still apply.
func NewGate(globalMax int) *Gate {
	return &Gate{
		globalMax:    globalMax,
		reservations: make(map[types.UID]reservation),
		ttl:          defaultReservationTTL,
		now:          time.Now,
	}
}

// RegisterIndexes wires the field index the gate relies on. It must be called before the
// manager starts.
func RegisterIndexes(ctx context.Context, mgr manager.Manager) error {
	return mgr.GetFieldIndexer().IndexField(ctx, &v1.NifiBatchJob{}, StateIndexKey,
		func(o client.Object) []string {
			batchJob, ok := o.(*v1.NifiBatchJob)
			if !ok || batchJob.Status.State == "" {
				return nil
			}
			return []string{string(batchJob.Status.State)}
		})
}

// TryAdmit reserves a slot for the run if both the global and per-flow caps allow it.
// A returned Decision with Admitted true means the caller owns a reservation and must
// eventually call Release, either when the run terminates or when creating its Job fails.
func (g *Gate) TryAdmit(ctx context.Context, c client.Client, batchJob *v1.NifiBatchJob) (Decision, error) {
	flowKey := batchJob.Spec.Flow.FlowKey()
	perFlowMax := batchJob.Spec.RunPolicy.GetMaxConcurrentRuns()

	// Count from the cache before taking the lock: the List can block on cache sync and
	// there is no reason to serialize every reconcile behind it.
	running, err := g.countRunning(ctx, c, "")
	if err != nil {
		return Decision{}, err
	}
	runningForFlow := 0
	if perFlowMax > 0 {
		if runningForFlow, err = g.countRunning(ctx, c, flowKey); err != nil {
			return Decision{}, err
		}
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	g.expireLocked()

	// A run that already holds a reservation is being retried through the same code path;
	// admit it again rather than deadlocking against its own slot.
	if _, held := g.reservations[batchJob.UID]; held {
		return Decision{Admitted: true}, nil
	}

	globalReserved, flowReserved := g.countReservationsLocked(flowKey)

	if g.globalMax > 0 && running+globalReserved >= g.globalMax {
		position, perr := g.queuePosition(ctx, c, batchJob, flowKey)
		if perr != nil {
			return Decision{}, perr
		}
		return Decision{
			Reason:        "operator-wide concurrency limit reached",
			QueuePosition: position,
		}, nil
	}

	if perFlowMax > 0 && runningForFlow+flowReserved >= int(perFlowMax) {
		position, perr := g.queuePosition(ctx, c, batchJob, flowKey)
		if perr != nil {
			return Decision{}, perr
		}
		return Decision{
			Reason:        "per-flow concurrency limit reached",
			QueuePosition: position,
		}, nil
	}

	// There is capacity. Before taking it, make sure this run is not jumping the queue.
	// Admission is otherwise decided by whichever reconcile happens to arrive first, which
	// under sustained load lets a run be overtaken again and again and never start.
	if free := freeSlots(g.globalMax, running+globalReserved, int(perFlowMax), runningForFlow+flowReserved); free >= 0 {
		ahead, perr := g.queuePosition(ctx, c, batchJob, flowKey)
		if perr != nil {
			return Decision{}, perr
		}
		if int(ahead) >= free {
			return Decision{
				Reason:        "waiting behind older queued runs of the same flow",
				QueuePosition: ahead,
			}, nil
		}
	}

	g.reservations[batchJob.UID] = reservation{flowKey: flowKey, at: g.now()}
	return Decision{Admitted: true}, nil
}

// freeSlots returns how many runs may still start, or -1 when no cap applies and fairness
// ordering is therefore unnecessary. A cap of zero or less means "unlimited" for that
// dimension; when both are unlimited there is nothing to queue behind.
func freeSlots(globalMax, globalUsed, perFlowMax, flowUsed int) int {
	free := -1
	if globalMax > 0 {
		free = max(globalMax-globalUsed, 0)
	}
	if perFlowMax > 0 {
		if flowFree := max(perFlowMax-flowUsed, 0); free < 0 || flowFree < free {
			free = flowFree
		}
	}
	return free
}

// Release frees a slot held for the given run. It is safe to call for a run that holds no
// reservation, which makes it safe to call unconditionally on the terminal and delete paths.
func (g *Gate) Release(uid types.UID) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.reservations, uid)
}

// Confirm drops the local reservation for a run that the cache now reports as Running.
// The cached object is authoritative from that point on, so keeping the reservation would
// double-count the slot.
func (g *Gate) Confirm(uid types.UID) {
	g.Release(uid)
}

// InFlight reports how many reservations are currently held. Exposed for metrics and tests.
func (g *Gate) InFlight() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.expireLocked()
	return len(g.reservations)
}

// countRunning returns the number of runs in the Running state, optionally narrowed to a
// single flow. Queued and Pending runs deliberately do not count: they hold no pod.
func (g *Gate) countRunning(ctx context.Context, c client.Client, flowKey string) (int, error) {
	list := &v1.NifiBatchJobList{}
	opts := []client.ListOption{
		client.MatchingFields{StateIndexKey: string(v1.BatchJobStateRunning)},
	}
	if flowKey != "" {
		opts = append(opts, client.MatchingLabels{v1.BatchFlowKeyLabel: flowKey})
	}
	if err := c.List(ctx, list, opts...); err != nil {
		return 0, err
	}
	return len(list.Items), nil
}

// queuePosition counts same-flow runs that are already Queued and rank ahead of this one, so
// a platform UI can render queue depth without inventing its own bookkeeping.
func (g *Gate) queuePosition(ctx context.Context, c client.Client, batchJob *v1.NifiBatchJob, flowKey string) (int32, error) {
	queued, err := g.listQueued(ctx, c, flowKey)
	if err != nil {
		return 0, err
	}
	var ahead int32
	for i := range queued {
		if queued[i].UID != batchJob.UID && ranksAhead(&queued[i], batchJob) {
			ahead++
		}
	}
	return ahead, nil
}

// listQueued returns the Queued runs for a flow.
func (g *Gate) listQueued(ctx context.Context, c client.Client, flowKey string) ([]v1.NifiBatchJob, error) {
	list := &v1.NifiBatchJobList{}
	opts := []client.ListOption{
		client.MatchingFields{StateIndexKey: string(v1.BatchJobStateQueued)},
		client.MatchingLabels{v1.BatchFlowKeyLabel: flowKey},
	}
	if err := c.List(ctx, list, opts...); err != nil {
		return nil, err
	}
	return list.Items, nil
}

// ranksAhead gives a total order over queued runs.
//
// creationTimestamp alone is not enough: it has one-second granularity, so a burst of runs
// submitted together all compare equal. That made every queue position report 0, and left
// admission order to whichever reconcile happened to run first — under sustained load a run
// could be overtaken indefinitely. Falling back to UID is arbitrary but stable, which is what
// actually matters: every replica and every reconcile agrees on the same order.
// Ordering prefers the controller-stamped enqueue annotation, which has sub-second precision.
// creationTimestamp is only a fallback, and a weak one: it serializes to RFC3339 seconds, so
// every run in a burst submitted within the same second compares equal and the order collapses
// onto the UID tiebreak, which bears no relation to arrival. UID remains the last resort purely
// so the order is total and stable -- an unstable order is what allows a run to be overtaken
// repeatedly and never start.
func ranksAhead(candidate, reference *v1.NifiBatchJob) bool {
	candidateAt, candidateOK := enqueuedAt(candidate)
	referenceAt, referenceOK := enqueuedAt(reference)
	if candidateOK && referenceOK && !candidateAt.Equal(referenceAt) {
		return candidateAt.Before(referenceAt)
	}

	if created := candidate.CreationTimestamp.Unix(); created != reference.CreationTimestamp.Unix() {
		return created < reference.CreationTimestamp.Unix()
	}
	return candidate.UID < reference.UID
}

// enqueuedAt parses the controller-stamped enqueue time, reporting whether it was usable.
func enqueuedAt(batchJob *v1.NifiBatchJob) (time.Time, bool) {
	raw, ok := batchJob.Annotations[v1.BatchEnqueuedAtAnnotation]
	if !ok {
		return time.Time{}, false
	}
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}, false
	}
	return parsed, true
}

// countReservationsLocked returns global and per-flow reservation counts. Callers must hold
// the mutex and must have expired stale entries first.
func (g *Gate) countReservationsLocked(flowKey string) (global, forFlow int) {
	for _, res := range g.reservations {
		global++
		if res.flowKey == flowKey {
			forFlow++
		}
	}
	return global, forFlow
}

// expireLocked drops reservations older than the TTL. Callers must hold the mutex.
func (g *Gate) expireLocked() {
	cutoff := g.now().Add(-g.ttl)
	for uid, res := range g.reservations {
		if res.at.Before(cutoff) {
			delete(g.reservations, uid)
		}
	}
}
