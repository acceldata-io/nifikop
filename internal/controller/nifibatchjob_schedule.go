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
	"fmt"
	"sort"
	"time"

	"github.com/robfig/cron/v3"
	"go.uber.org/zap"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/konpyutaika/nifikop/api/v1"
)

const (
	// maxMissedSchedules bounds how far back the controller will walk looking for firings it
	// missed. Past this point it refuses to guess rather than launching a stampede of
	// catch-up runs after a long outage, which is exactly when the cluster can least take it.
	maxMissedSchedules = 100
	// maxScheduleRequeue caps how long a scheduler sleeps between reconciles, so
	// status.nextScheduleTime stays fresh and a suspend takes effect promptly.
	maxScheduleRequeue = 5 * time.Minute
	// childNameMaxPrefix leaves room for the "-<unix seconds>" suffix on child run names.
	childNameMaxPrefix = 40
)

// reconcileSchedule drives a NifiBatchJob that owns a cron schedule. It creates child runs
// and never executes a dataflow itself.
func (r *NifiBatchJobReconciler) reconcileSchedule(ctx context.Context, instance *v1.NifiBatchJob,
	interval time.Duration) (reconcile.Result, error) {
	currentStatus := *instance.Status.DeepCopy()
	schedule := instance.Spec.Schedule
	instance.Status.State = v1.BatchJobStateScheduling

	cronSchedule, err := parseCron(schedule)
	if err != nil {
		r.Recorder.Event(instance, corev1.EventTypeWarning, "InvalidSchedule", err.Error())
		// A bad cron expression is a spec error. Requeueing on a timer would just log the
		// same failure forever; the watch will bring us back when the spec is fixed.
		// Record it as a condition too: Events expire, and a schedule that silently never
		// fires is exactly the failure an operator needs to be able to see hours later.
		instance.Status.NextScheduleTime = nil
		setCondition(instance, v1.BatchJobConditionAdmitted, metav1.ConditionFalse,
			"InvalidSchedule", err.Error())
		if serr := r.updateStatus(ctx, instance, currentStatus); serr != nil {
			return r.statusResult(serr, instance.Name)
		}
		return Reconciled()
	}

	children, err := r.listChildRuns(ctx, instance)
	if err != nil {
		return RequeueWithError(r.Log, "failed to list child runs of NifiBatchJob "+instance.Name, err)
	}
	active, succeeded, failed := classifyRuns(children)

	instance.Status.ActiveRuns = runNames(active)

	if err := r.pruneRunHistory(ctx, succeeded, schedule.GetSuccessfulRunsHistoryLimit()); err != nil {
		return RequeueWithError(r.Log, "failed to prune successful runs of "+instance.Name, err)
	}
	if err := r.pruneRunHistory(ctx, failed, schedule.GetFailedRunsHistoryLimit()); err != nil {
		return RequeueWithError(r.Log, "failed to prune failed runs of "+instance.Name, err)
	}

	if schedule.IsSuspended() {
		instance.Status.NextScheduleTime = nil
		if err := r.updateStatus(ctx, instance, currentStatus); err != nil {
			return r.statusResult(err, instance.Name)
		}
		return RequeueAfter(interval)
	}

	now := time.Now()
	scheduledTime, err := mostRecentScheduleTime(instance, cronSchedule, now)
	if err != nil {
		r.Recorder.Event(instance, corev1.EventTypeWarning, "TooManyMissedSchedules", err.Error())
		r.Log.Error("Refusing to back-fill missed schedules",
			zap.String("batchJob", instance.Name), zap.Error(err))
		// Skip the backlog entirely and resume from now, so the schedule self-heals.
		resumeFrom := metav1.NewTime(now)
		instance.Status.LastScheduleTime = &resumeFrom
		scheduledTime = nil
	}

	// Before deciding anything, ask the API whether this slot's child already exists.
	//
	// Creating a child re-enqueues this parent through Owns(&NifiBatchJob{}), and that
	// follow-up reconcile reads the parent from the informer cache, which can still hold a
	// snapshot from before lastScheduleTime was written. Without this check the slot is
	// re-evaluated, the child just created counts as "active", and Forbid reports a firing as
	// skipped that in fact happened. The child's existence is the only authoritative answer,
	// and it does not depend on cache freshness.
	if scheduledTime != nil {
		fired, ferr := r.slotAlreadyFired(ctx, instance, *scheduledTime)
		if ferr != nil {
			return RequeueWithError(r.Log, "failed to check for an existing run of "+instance.Name, ferr)
		}
		if fired {
			if instance.Status.LastScheduleTime == nil ||
				instance.Status.LastScheduleTime.Time.Before(*scheduledTime) {
				recorded := metav1.NewTime(*scheduledTime)
				instance.Status.LastScheduleTime = &recorded
			}
			scheduledTime = nil
		}
	}

	if scheduledTime != nil {
		start, consume := r.evaluateFiring(instance, *scheduledTime, now, active)
		if start {
			if err := r.startScheduledRun(ctx, instance, *scheduledTime, active); err != nil {
				return RequeueWithError(r.Log, "failed to start scheduled run of "+instance.Name, err)
			}
		}
		// A slot is consumed whether or not it ran. Leaving a skipped slot unconsumed keeps it
		// "due", so it would be back-filled the moment capacity appeared -- reporting the same
		// slot as both skipped and created, and running work the policy said to skip.
		if consume {
			recorded := metav1.NewTime(*scheduledTime)
			instance.Status.LastScheduleTime = &recorded
		}
	}

	next := cronSchedule.Next(now)
	nextSchedule := metav1.NewTime(next)
	instance.Status.NextScheduleTime = &nextSchedule

	if err := r.updateStatus(ctx, instance, currentStatus); err != nil {
		return r.statusResult(err, instance.Name)
	}

	return RequeueAfter(requeueForNext(next, now))
}

// evaluateFiring decides what to do with a due slot.
//
// It returns whether to start a run, and whether the slot is finished with. Those are separate
// answers: a slot that Forbid or the starting deadline turns away is finished with even though
// nothing ran. This mirrors Kubernetes CronJob semantics, where a skipped occurrence is skipped
// permanently rather than queued up for later.
func (r *NifiBatchJobReconciler) evaluateFiring(instance *v1.NifiBatchJob, scheduledTime, now time.Time,
	active []*v1.NifiBatchJob) (start, consume bool) {
	schedule := instance.Spec.Schedule

	// Already handled -- neither run it nor re-record it.
	if instance.Status.LastScheduleTime != nil && !scheduledTime.After(instance.Status.LastScheduleTime.Time) {
		return false, false
	}

	if schedule.StartingDeadlineSeconds != nil {
		deadline := scheduledTime.Add(time.Duration(*schedule.StartingDeadlineSeconds) * time.Second)
		if now.After(deadline) {
			r.Recorder.Event(instance, corev1.EventTypeWarning, "MissedSchedule",
				fmt.Sprintf("Skipped firing at %s: past startingDeadlineSeconds", scheduledTime.Format(time.RFC3339)))
			return false, true
		}
	}

	if len(active) > 0 && schedule.GetConcurrencyPolicy() == v1.ForbidBatchConcurrency {
		r.Recorder.Event(instance, corev1.EventTypeNormal, "ConcurrencyForbidden",
			fmt.Sprintf("Skipped firing at %s: %d run(s) still active",
				scheduledTime.Format(time.RFC3339), len(active)))
		return false, true
	}

	return true, true
}

// startScheduledRun applies the Replace policy if needed and creates the child run.
func (r *NifiBatchJobReconciler) startScheduledRun(ctx context.Context, instance *v1.NifiBatchJob,
	scheduledTime time.Time, active []*v1.NifiBatchJob) error {
	if len(active) > 0 && instance.Spec.Schedule.GetConcurrencyPolicy() == v1.ReplaceBatchConcurrency {
		for _, run := range active {
			if err := r.Client.Delete(ctx, run, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil &&
				!apierrors.IsNotFound(err) {
				return err
			}
			r.Recorder.Event(instance, corev1.EventTypeNormal, "ReplacedRun",
				fmt.Sprintf("Deleted active run %s to make way for the new firing", run.Name))
		}
	}

	child := &v1.NifiBatchJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:        childRunName(instance, scheduledTime),
			Namespace:   instance.Namespace,
			Labels:      childRunLabels(instance),
			Annotations: map[string]string{"nifi.konpyutaika.com/scheduled-at": scheduledTime.UTC().Format(time.RFC3339)},
		},
		Spec: *instance.Spec.DeepCopy(),
	}
	// A child is a plain run. Leaving the schedule on it would make it a scheduler too, and
	// each firing would spawn another scheduler.
	child.Spec.Schedule = nil

	if err := controllerutil.SetControllerReference(instance, child, r.Scheme); err != nil {
		return err
	}

	if err := r.Client.Create(ctx, child); err != nil {
		// Names are derived from the scheduled time, so a duplicate means this firing was
		// already handled by an earlier reconcile. That is success, not an error.
		if apierrors.IsAlreadyExists(err) {
			return nil
		}
		return err
	}

	r.Recorder.Event(instance, corev1.EventTypeNormal, "ScheduledRun",
		fmt.Sprintf("Created run %s for firing at %s", child.Name, scheduledTime.Format(time.RFC3339)))
	r.Log.Info("Created scheduled NifiBatchJob run",
		zap.String("schedule", instance.Name), zap.String("run", child.Name))
	return nil
}

// slotAlreadyFired reports whether the child run for a scheduled slot already exists. Child
// names are derived from the slot time, so the name alone answers the question. The read goes
// through the API reader: the informer cache is exactly what cannot be trusted here.
func (r *NifiBatchJobReconciler) slotAlreadyFired(ctx context.Context, instance *v1.NifiBatchJob,
	scheduledTime time.Time) (bool, error) {
	key := client.ObjectKey{
		Name:      childRunName(instance, scheduledTime),
		Namespace: instance.Namespace,
	}
	child := &v1.NifiBatchJob{}
	if err := r.DirectClient.Get(ctx, key, child); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	// Only a child this scheduler owns counts; an unrelated object that happens to collide on
	// the name must not silently suppress a firing.
	return metav1.IsControlledBy(child, instance), nil
}

// listChildRuns returns the runs created by a scheduler.
func (r *NifiBatchJobReconciler) listChildRuns(ctx context.Context, instance *v1.NifiBatchJob) ([]*v1.NifiBatchJob, error) {
	list := &v1.NifiBatchJobList{}
	err := r.Client.List(ctx, list,
		client.InNamespace(instance.Namespace),
		client.MatchingLabels{v1.BatchScheduleLabel: truncateName(instance.Name, 63)})
	if err != nil {
		return nil, err
	}

	runs := make([]*v1.NifiBatchJob, 0, len(list.Items))
	for i := range list.Items {
		run := &list.Items[i]
		// The label alone is not proof of ownership; a user could apply it by hand.
		if metav1.IsControlledBy(run, instance) {
			runs = append(runs, run)
		}
	}
	return runs, nil
}

// pruneRunHistory deletes the oldest runs beyond the retention limit. Unbounded history is
// the fastest way to fill etcd when a schedule fires thousands of times a day.
func (r *NifiBatchJobReconciler) pruneRunHistory(ctx context.Context, runs []*v1.NifiBatchJob, limit int32) error {
	keep := int(limit)
	if keep < 0 || len(runs) <= keep {
		return nil
	}

	sort.Slice(runs, func(i, j int) bool {
		return runCompletionOrder(runs[i]).Before(runCompletionOrder(runs[j]))
	})

	for _, run := range runs[:len(runs)-keep] {
		if err := r.Client.Delete(ctx, run, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil &&
			!apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

// parseCron builds a schedule, honoring the optional time zone.
func parseCron(schedule *v1.BatchSchedule) (cron.Schedule, error) {
	spec := schedule.Cron
	if schedule.TimeZone != nil && *schedule.TimeZone != "" {
		spec = fmt.Sprintf("CRON_TZ=%s %s", *schedule.TimeZone, spec)
	}
	parsed, err := cron.ParseStandard(spec)
	if err != nil {
		return nil, fmt.Errorf("invalid schedule %q: %w", spec, err)
	}
	return parsed, nil
}

// mostRecentScheduleTime returns the latest firing at or before now that has not been run,
// or nil when there is nothing due. It errors when the backlog is implausibly long.
func mostRecentScheduleTime(instance *v1.NifiBatchJob, schedule cron.Schedule, now time.Time) (*time.Time, error) {
	earliest := instance.CreationTimestamp.Time
	if instance.Status.LastScheduleTime != nil {
		earliest = instance.Status.LastScheduleTime.Time
	}
	if deadline := instance.Spec.Schedule.StartingDeadlineSeconds; deadline != nil {
		if cutoff := now.Add(-time.Duration(*deadline) * time.Second); cutoff.After(earliest) {
			earliest = cutoff
		}
	}

	var last *time.Time
	count := 0
	for t := schedule.Next(earliest); !t.After(now); t = schedule.Next(t) {
		scheduled := t
		last = &scheduled
		count++
		if count > maxMissedSchedules {
			return nil, fmt.Errorf(
				"more than %d missed firings since %s; skipping the backlog and resuming from now",
				maxMissedSchedules, earliest.Format(time.RFC3339))
		}
	}
	return last, nil
}

// classifyRuns splits child runs into active, succeeded and failed.
func classifyRuns(runs []*v1.NifiBatchJob) (active, succeeded, failed []*v1.NifiBatchJob) {
	for _, run := range runs {
		switch run.Status.State {
		case v1.BatchJobStateSucceeded:
			succeeded = append(succeeded, run)
		case v1.BatchJobStateFailed, v1.BatchJobStateUnknown:
			// Unknown is retained under the failed-history limit. It is not a success, and it
			// needs to stay visible long enough for someone to adjudicate it.
			failed = append(failed, run)
		case v1.BatchJobStatePending, v1.BatchJobStateQueued, v1.BatchJobStateRunning,
			v1.BatchJobStateScheduling:
			active = append(active, run)
		default:
			// The empty state of a run the controller has not reached yet. It must count as
			// active or a Forbid policy would let a duplicate through.
			active = append(active, run)
		}
	}
	return active, succeeded, failed
}

func runNames(runs []*v1.NifiBatchJob) []string {
	if len(runs) == 0 {
		return nil
	}
	names := make([]string, 0, len(runs))
	for _, run := range runs {
		names = append(names, run.Name)
	}
	sort.Strings(names)
	return names
}

// runCompletionOrder gives a sortable timestamp for history pruning, falling back to
// creation time for runs that never recorded a completion.
func runCompletionOrder(run *v1.NifiBatchJob) time.Time {
	if run.Status.CompletionTime != nil {
		return run.Status.CompletionTime.Time
	}
	return run.CreationTimestamp.Time
}

func childRunName(instance *v1.NifiBatchJob, scheduledTime time.Time) string {
	return fmt.Sprintf("%s-%d", truncateName(instance.Name, childNameMaxPrefix), scheduledTime.Unix())
}

func childRunLabels(instance *v1.NifiBatchJob) map[string]string {
	labels := map[string]string{}
	for key, value := range instance.Labels {
		labels[key] = value
	}
	labels[v1.BatchManagedByLabel] = v1.BatchManagedByValue
	labels[v1.BatchScheduleLabel] = truncateName(instance.Name, 63)
	labels[v1.BatchFlowKeyLabel] = truncateName(instance.Spec.Flow.FlowKey(), 63)
	return labels
}

// requeueForNext keeps the sleep bounded so status stays fresh and suspends take effect.
func requeueForNext(next, now time.Time) time.Duration {
	wait := next.Sub(now)
	if wait <= 0 {
		return time.Second
	}
	if wait > maxScheduleRequeue {
		return maxScheduleRequeue
	}
	return wait
}

func truncateName(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen]
}
