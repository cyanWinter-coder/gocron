package gocron

import (
	"sync"

	"github.com/google/uuid"
)

// runID identifies a single dispatch of a job. Every event emitted for a
// run — queued, started, skipped, completed, failed or canceled — carries
// the same run_id so operators (and dashboards built on top of the logs)
// can follow one invocation across the scheduler, the executor and the
// job's own worker goroutine.
//
// A run is created when the scheduler hands a job to the executor and is
// retired when the executor reports a terminal outcome for it. A job that
// is rescheduled produces a new run, with a new run_id, for its next
// dispatch; that is what makes it possible to tell "this tick ran" apart
// from "the next tick ran".
type runID string

func newRunID() runID {
	return runID(uuid.NewString())
}

// Diagnostic event names emitted as the "event" field of log records.
// The messages themselves ("gocron: job queued", ...) are human-readable;
// these values are the stable, machine-readable counterpart.
const (
	logEventJobQueued              = "job_queued"
	logEventJobStarted             = "job_started"
	logEventJobSkipped             = "job_skipped"
	logEventJobCompleted           = "job_completed"
	logEventJobFailed              = "job_failed"
	logEventJobCanceled            = "job_canceled"
	logEventSchedulerStarted       = "scheduler_started"
	logEventSchedulerStopRequested = "scheduler_stop_requested"
	logEventExecutorStopRequested  = "executor_stop_requested"
	logEventSchedulerStopWaiting   = "scheduler_stop_waiting"
	logEventExecutorStopDrained    = "executor_stop_drained"
	logEventSchedulerStopped       = "scheduler_stopped"
)

// runRef is a snapshot of a tracked run. It is copied out of the tracker
// so logging never happens while the tracker's mutex is held: a slow or
// panicking Logger must not serialize (or stall) run state transitions.
type runRef struct {
	id       runID
	jobID    uuid.UUID
	jobName  string
	started  bool
	terminal bool
}

// runDiagnostics tracks the lifecycle of in-flight runs. It exists for
// two purposes:
//
//  1. deduplicating terminal events. A run can be observed by more than
//     one goroutine at once (for example, a task returns while the
//     scheduler is shutting down, or StopJobs is called twice); the
//     completion path may then be reached more than once. Only the first
//     terminal transition is reported.
//  2. counting queued work during a stop. Runs that were enqueued but
//     never started are the ones that end up "unexplained" in a stop
//     trace, so the tracker can enumerate them when the executor drains.
//
// All methods are safe for concurrent use and safe to call on a nil
// tracker (older internal constructors and tests do not initialize one).
type runDiagnostics struct {
	mu sync.Mutex
	// runs is keyed by run_id and holds the latest state for each run.
	runs map[runID]*runRef
	// order records insertion order so old terminal entries can be
	// evicted without scanning the whole map. It is bounded by
	// maxTrackedRuns; non-terminal runs are never evicted.
	order []runID
}

// maxTrackedRuns bounds the diagnostic memory footprint of a long-lived
// scheduler. Terminal runs only need to be remembered long enough to
// absorb late duplicate callbacks around a stop; queued runs are always
// retained because they still have a lifecycle left to report.
const maxTrackedRuns = 4096

func newRunDiagnostics() *runDiagnostics {
	return &runDiagnostics{
		runs: make(map[runID]*runRef),
	}
}

// newRun registers a queued run and returns its identifier.
func (d *runDiagnostics) newRun(jobID uuid.UUID, jobName string) runRef {
	if d == nil {
		return runRef{}
	}
	id := newRunID()
	ref := runRef{id: id, jobID: jobID, jobName: jobName}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.evictLocked()
	d.runs[id] = &ref
	d.order = append(d.order, id)
	return ref
}

// start transitions a queued run to started. It returns false when the
// run is unknown, was already started, or has already reached a terminal
// state; callers use that to avoid emitting duplicate start events.
func (d *runDiagnostics) start(id runID) (runRef, bool) {
	if d == nil || id == "" {
		return runRef{}, false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	ref, ok := d.runs[id]
	if !ok || ref.started || ref.terminal {
		return runRef{}, false
	}
	ref.started = true
	snapshot := *ref
	return snapshot, true
}

// terminal marks a run as finished and returns the run's snapshot. It
// returns false when this call lost the race to a previously recorded
// terminal state (or when the run is unknown). Only the winner should
// append the terminal log record.
func (d *runDiagnostics) terminal(id runID) (runRef, bool) {
	if d == nil || id == "" {
		return runRef{}, false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	ref, ok := d.runs[id]
	if !ok || ref.terminal {
		return runRef{}, false
	}
	ref.terminal = true
	snapshot := *ref
	return snapshot, true
}

// queued returns snapshots for runs that are still waiting to start.
func (d *runDiagnostics) queued() []runRef {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []runRef
	for _, id := range d.order {
		ref, ok := d.runs[id]
		if !ok || ref.started || ref.terminal {
			continue
		}
		out = append(out, *ref)
	}
	return out
}

// queuedCount returns the number of runs waiting to start. It is used by
// tests and by callers that only need the depth, not the identities.
func (d *runDiagnostics) queuedCount() int {
	return len(d.queued())
}

// abandonQueued marks every waiting run as canceled and returns the
// affected snapshots. The executor calls this once its stop has drained
// (or timed out): no waiting run can start after the executor context is
// canceled, so the remaining queue entries are terminal.
func (d *runDiagnostics) abandonQueued() []runRef {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []runRef
	for _, id := range d.order {
		ref, ok := d.runs[id]
		if !ok || ref.terminal || ref.started {
			continue
		}
		ref.terminal = true
		out = append(out, *ref)
	}
	return out
}

// neverStarted counts how many of the supplied runs never reached the
// started state. Callers pass the runs observed as waiting when a stop
// was requested, so a run that started and finished in the meantime is
// not miscounted as lost.
func (d *runDiagnostics) neverStarted(waiting []runRef) int {
	if d == nil {
		return 0
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	var count int
	for _, waitingRun := range waiting {
		ref, ok := d.runs[waitingRun.id]
		if ok && !ref.started {
			count++
		}
	}
	return count
}

// evictLocked removes the oldest terminal runs when the tracker is at
// capacity. Queued/started runs are never discarded; during a stop they
// are exactly the entries the diagnostic summary needs. Terminal runs
// only need to survive long enough to absorb a late duplicate callback
// around a stop, so evicting them is safe.
func (d *runDiagnostics) evictLocked() {
	if len(d.runs) < maxTrackedRuns {
		return
	}
	// Walk the insertion-order queue looking for a terminal run. The
	// queue is bounded by the number of runs registered since the last
	// successful eviction, so this stays cheap: every registration that
	// passes through here either evicts one entry or, when all entries
	// are live, leaves the queue untouched until a run finishes.
	for i, id := range d.order {
		ref, ok := d.runs[id]
		if !ok {
			d.order = append(d.order[:i], d.order[i+1:]...)
			return
		}
		if ref.terminal {
			delete(d.runs, id)
			d.order = append(d.order[:i], d.order[i+1:]...)
			return
		}
	}
	// Everything tracked is still live. Keep it: dropping a live run
	// would hide it from the stop summary. The map may exceed the soft
	// cap until one finishes and a later insertion prunes it.
}

// safeLog calls a Logger without allowing a faulty implementation to
// affect scheduling. Logger implementations do not return errors, so a
// failing sink manifests as a panic (a nil underlying writer, a bad
// formatter, a closed file handle wrapped in a panicking logger, ...).
// Recovering here keeps the scheduler's outcome and cleanup unchanged:
// the log record is simply lost.
func safeLog(logger Logger, level LogLevel, msg string, args ...any) {
	if logger == nil {
		return
	}
	defer func() {
		_ = recover()
	}()
	switch level {
	case LogLevelError:
		logger.Error(msg, args...)
	case LogLevelWarn:
		logger.Warn(msg, args...)
	case LogLevelInfo:
		logger.Info(msg, args...)
	default:
		logger.Debug(msg, args...)
	}
}
