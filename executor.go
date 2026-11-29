package gocron

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jonboulle/clockwork"

	"github.com/google/uuid"
)

type executor struct {
	// context used for shutting down
	ctx context.Context
	// cancel used by the executor to signal a stop of it's functions
	cancel context.CancelFunc
	// clock used for regular time or mocking time
	clock clockwork.Clock
	// the executor's logger
	logger Logger

	// generation identifies the current executor start. It is advanced by
	// the executor goroutine for every start and stamped onto all work
	// accepted during that start. Runners drop work stamped with an older
	// generation, so pre-stop work still queued in a buffered channel can
	// never execute (or write job state) after a restart.
	generation uint64

	// receives jobs scheduled to execute
	jobsIn chan jobIn
	// sends out jobs for rescheduling
	jobsOutForRescheduling chan uuid.UUID
	// sends out jobs once completed
	jobsOutCompleted chan jobOutCompleted
	// used to request jobs from the scheduler
	jobOutRequest chan *jobOutRequest

	// sends out job needs to update the next runs
	jobUpdateNextRuns chan uuid.UUID

	// used by the executor to receive a stop signal from the scheduler
	stopCh chan struct{}
	// ensure that stop runs before the next call to start and only runs once
	stopOnce *sync.Once
	// the timeout value when stopping
	stopTimeout time.Duration
	// used to signal that the executor has completed shutdown
	done chan error

	// runners for any singleton type jobs
	// map[uuid.UUID]singletonRunner
	singletonRunners *sync.Map
	// config for limit mode
	limitMode *limitModeConfig
	// the elector when running distributed instances
	elector Elector
	// the locker when running distributed instances
	locker Locker
	// monitor for reporting metrics
	monitor Monitor
	// monitorStatus for reporting metrics
	monitorStatus MonitorStatus
	// reference to parent scheduler for lifecycle notifications
	scheduler *scheduler
	// channel to send job timing updates back to the scheduler
	jobTimingUpdateCh chan jobTimingUpdate
}

type jobTimingUpdate struct {
	id          uuid.UUID
	startedAt   time.Time
	completedAt time.Time
}

// jobOutCompleted signals that a scheduled invocation of a job has
// reached its completion point in the executor. skipped is true when
// the run was aborted before the task function ran (for example, by
// BeforeJobRunsSkipIfBeforeFuncErrors); the scheduler uses this to
// avoid consuming a WithLimitedRuns slot for a run that never
// actually executed.
type jobOutCompleted struct {
	id      uuid.UUID
	skipped bool
}

type jobIn struct {
	id            uuid.UUID
	shouldSendOut bool
	// run identifies the executor generation that accepted this job. A
	// runner from a later generation drops queued work stamped with an
	// older generation, so a stop cannot be followed by a late execution
	// of pre-stop work after a restart. Zero means "unstamped" and is
	// accepted (used by unit tests that drive the runners directly).
	run uint64
	// slot owns the limit-mode reschedule token acquired for this job, if
	// any. Exactly one component owns it at a time: the producer transfers
	// ownership to the runner when the send succeeds, and the runner
	// releases it on every terminal path (completion, skip, panic,
	// cancellation and stale-drop alike). Nil for wait mode and standard
	// jobs.
	slot *runSlot
}

// runSlot owns a single limit-mode reschedule token. release is
// idempotent so that every terminal path of a dispatch can release it
// without risking a double release or a negative capacity. This is the
// "temporary resource cleaned by an idempotent path" guarantee: no slot
// can leak regardless of which exit the dispatch takes.
type runSlot struct {
	limiter chan struct{}
	once    sync.Once
}

func (s *runSlot) release() {
	if s == nil || s.limiter == nil {
		return
	}
	s.once.Do(func() { <-s.limiter })
}

// acquireLimitSlot non-blockingly takes a token from limiter and returns
// a slot that owns it. It reports false when no token is available, which
// for limit-mode is the signal to reschedule the run for a later tick.
func acquireLimitSlot(limiter chan struct{}) (*runSlot, bool) {
	if limiter == nil {
		return nil, false
	}
	select {
	case limiter <- struct{}{}:
		return &runSlot{limiter: limiter}, true
	default:
		return nil, false
	}
}

type singletonRunner struct {
	in                chan jobIn
	rescheduleLimiter chan struct{}
}

type limitModeConfig struct {
	started           bool
	mode              LimitMode
	limit             uint
	rescheduleLimiter chan struct{}
	in                chan jobIn
	// singletonJobs is used to track singleton jobs that are running
	// in the limit mode runner. This is used to prevent the same job
	// from running multiple times across limit mode runners when both
	// a limit mode and singleton mode are enabled.
	singletonJobs   map[uuid.UUID]struct{}
	singletonJobsMu sync.Mutex
}

func (e *executor) start() {
	e.logger.Debug("gocron: executor started")

	// creating the executor's context here as the executor
	// is the only goroutine that should access this context
	// any other uses within the executor should create a context
	// using the executor context as parent.
	e.ctx, e.cancel = context.WithCancel(context.Background())
	e.stopOnce = &sync.Once{}

	// Each start begins a new generation. Work accepted during this start
	// is stamped with gen, and runners drop anything stamped earlier, so a
	// dispatch that was still queued when the previous run stopped can
	// never execute after a restart.
	gen := atomic.AddUint64(&e.generation, 1)

	// standardJobsWg tracks the standard (non-singleton, non-limit-mode) jobs in flight.
	standardJobsWg := &waitGroupWithMutex{}

	singletonJobsWg := &waitGroupWithMutex{}

	limitModeJobsWg := &waitGroupWithMutex{}

	// create a fresh map for tracking singleton runners
	e.singletonRunners = &sync.Map{}

	if e.limitMode != nil {
		// Start from clean limit-mode bookkeeping. A previous run that
		// panicked or timed out may have left a singleton marked as
		// running; that mark must not make the job look "already
		// running" forever.
		e.limitMode.singletonJobsMu.Lock()
		e.limitMode.singletonJobs = make(map[uuid.UUID]struct{})
		e.limitMode.singletonJobsMu.Unlock()

		// Discard work left in the shared queue by the previous run.
		// Its runners have already stopped, so nothing else would release
		// the reschedule tokens attached to those entries.
		e.drainStaleLimitQueue()
	}

	// start the for-loop that is the executor
	// selecting on channels for work to do
	for {
		select {
		// job ids in are sent from 1 of 2 places:
		// 1. the scheduler sends directly when jobs
		//    are run immediately.
		// 2. sent from time.AfterFuncs in which job schedules
		// 	  are spun up by the scheduler
		case jIn := <-e.jobsIn:
			jIn.run = gen
			select {
			case <-e.stopCh:
				e.stop(standardJobsWg, singletonJobsWg, limitModeJobsWg)
				return
			default:
			}
			// this context is used to handle cancellation of the executor
			// on requests for a job to the scheduler via requestJobCtx
			ctx, cancel := context.WithCancel(e.ctx)

			if e.limitMode != nil && !e.limitMode.started {
				// check if we are already running the limit mode runners
				// if not, spin up the required number i.e. limit!
				e.limitMode.started = true
				for i := e.limitMode.limit; i > 0; i-- {
					limitModeJobsWg.Add(1)
					go e.limitModeRunner(e.ctx, "limitMode-"+strconv.Itoa(int(i)), e.limitMode.in, limitModeJobsWg, e.limitMode.mode, e.limitMode.rescheduleLimiter)
				}
			}

			// spin off into a goroutine to unblock the executor and
			// allow for processing for more work
			go func(executorCtx context.Context) {
				// make sure to cancel the above context per the docs:
				// Canceling this context releases resources associated with it, so code should
				// call cancel as soon as the operations running in this Context complete.
				defer cancel()

				// check for limit mode - this spins up a separate runner which handles
				// limiting the total number of concurrently running jobs
				if e.limitMode != nil {
					if e.limitMode.mode == LimitModeReschedule {
						slot, ok := acquireLimitSlot(e.limitMode.rescheduleLimiter)
						if !ok {
							// all runners are busy, reschedule the work for later
							// which means we just skip it here and do nothing
							// TODO when metrics are added, this should increment a rescheduled metric
							// Notify concurrency limit reached if monitor is configured
							if e.scheduler != nil && e.scheduler.schedulerMonitor != nil {
								ctx2, cancel2 := context.WithCancel(executorCtx)
								job := requestJobCtx(ctx2, jIn.id, e.jobOutRequest)
								cancel2()
								if job != nil {
									e.scheduler.notifyConcurrencyLimitReached("limit", e.scheduler.jobFromInternalJob(*job))
								}
							}
							e.sendOutForRescheduling(executorCtx, &jIn)
							e.sendOutForNextRunUpdate(executorCtx, &jIn)
							return
						}
						jIn.slot = slot
						// The runner that dequeues the job owns the token
						// from here on. If the send never happens (executor
						// stopping) the token must be handed back here.
						select {
						case e.limitMode.in <- jIn:
						case <-executorCtx.Done():
							slot.release()
						}
					} else {
						// since we're not using LimitModeReschedule, but instead using LimitModeWait
						// we do want to queue up the work to the limit mode runners and allow them
						// to work through the channel backlog. A hard limit of 1000 is in place
						// at which point this call would block.
						// TODO when metrics are added, this should increment a wait metric
						// For intervalFromCompletion, skip rescheduling here - it will happen after job completes
						if j := requestJobCtx(ctx, jIn.id, e.jobOutRequest); j == nil || !j.intervalFromCompletion {
							e.sendOutForRescheduling(ctx, &jIn)
						}
						select {
						case e.limitMode.in <- jIn:
						case <-executorCtx.Done():
						}
					}
				} else {
					// no limit mode, so we're either running a regular job or
					// a job with a singleton mode
					//
					// get the job, so we can figure out what kind it is and how
					// to execute it
					j := requestJobCtx(ctx, jIn.id, e.jobOutRequest)
					if j == nil {
						// safety check as it'd be strange bug if this occurred
						return
					}
					if j.singletonMode {
						// for singleton mode, get the existing runner for the job
						// or spin up a new one
						runner := &singletonRunner{}
						runnerSrc, ok := e.singletonRunners.Load(jIn.id)
						if !ok {
							runner.in = make(chan jobIn, defaultSingletonQueueBuffer)
							if j.singletonLimitMode == LimitModeReschedule {
								runner.rescheduleLimiter = make(chan struct{}, 1)
							}
							e.singletonRunners.Store(jIn.id, runner)
							singletonJobsWg.Add(1)
							go e.singletonModeRunner(e.ctx, "singleton-"+jIn.id.String(), runner.in, singletonJobsWg, j.singletonLimitMode, runner.rescheduleLimiter)
						} else {
							runner = runnerSrc.(*singletonRunner)
						}

						if j.singletonLimitMode == LimitModeReschedule {
							// reschedule mode uses the limiter channel to check
							// for a running job and reschedules if the channel is full.
							slot, ok := acquireLimitSlot(runner.rescheduleLimiter)
							if !ok {
								// runner is busy, reschedule the work for later
								// which means we just skip it here and do nothing
								e.incrementJobCounter(*j, SingletonRescheduled)
								e.sendOutForRescheduling(executorCtx, &jIn)
								e.sendOutForNextRunUpdate(executorCtx, &jIn)
								// Notify concurrency limit reached if monitor is configured
								if e.scheduler != nil && e.scheduler.schedulerMonitor != nil {
									e.scheduler.notifyConcurrencyLimitReached("singleton", e.scheduler.jobFromInternalJob(*j))
								}
								return
							}
							jIn.slot = slot
							select {
							case runner.in <- jIn:
								// For intervalFromCompletion, skip rescheduling here - it will happen after job completes
								if !j.intervalFromCompletion {
									e.sendOutForRescheduling(executorCtx, &jIn)
								}
							case <-executorCtx.Done():
								// The runner never accepted the job, so it
								// cannot release the token for us.
								slot.release()
							}
						} else {
							// wait mode, fill up that queue (buffered channel, so it's ok)
							select {
							case runner.in <- jIn:
								// For intervalFromCompletion, skip rescheduling here - it will happen after job completes
								if !j.intervalFromCompletion {
									e.sendOutForRescheduling(executorCtx, &jIn)
								}
							case <-executorCtx.Done():
							}
						}
					} else {
						select {
						case <-executorCtx.Done():
							return
						default:
						}
						// we've gotten to the basic / standard jobs --
						// the ones without anything special that just want
						// to be run. Add to the WaitGroup so that
						// stopping or shutting down can wait for the jobs to
						// complete.
						standardJobsWg.Add(1)
						go func(j internalJob, jIn jobIn, executorCtx context.Context) {
							// Done must run even if the job panics, otherwise
							// stop would wait for a goroutine that is gone.
							defer standardJobsWg.Done()
							e.runJobGuarded(executorCtx, j, jIn)
						}(*j, jIn, executorCtx)
					}
				}
			}(e.ctx)
		case <-e.stopCh:
			e.stop(standardJobsWg, singletonJobsWg, limitModeJobsWg)
			return
		}
	}
}

// drainStaleLimitQueue removes entries left in the limit-mode queue from
// a previous executor run and releases whatever slot each of them owned.
// It is called from start before any new dispatch is accepted, so every
// entry it observes belongs to an earlier generation. Releasing through
// releaseDispatchSlot keeps the release idempotent and also covers the
// legacy no-slot shape.
func (e *executor) drainStaleLimitQueue() {
	for {
		select {
		case jIn := <-e.limitMode.in:
			e.releaseDispatchSlot(jIn, e.limitMode.mode, e.limitMode.rescheduleLimiter)
		default:
			return
		}
	}
}

// belongsToCurrentRun reports whether jIn was accepted during the
// executor run that is still current. Stale dispatches are dropped
// without touching any job state, preserving the invariant that an
// uncommitted result is never published.
func (e *executor) belongsToCurrentRun(jIn jobIn) bool {
	if jIn.run == 0 {
		// Unstamped work (unit tests driving a runner directly) is
		// accepted as before.
		return true
	}
	return jIn.run == atomic.LoadUint64(&e.generation)
}

func (e *executor) sendOutForRescheduling(ctx context.Context, jIn *jobIn) {
	if jIn.shouldSendOut {
		select {
		case e.jobsOutForRescheduling <- jIn.id:
		case <-ctx.Done():
			return
		}
	}
	// we need to set this to false now, because to handle
	// non-limit jobs, we send out from the e.runJob function
	// and in this case we don't want to send out twice.
	jIn.shouldSendOut = false
}

func (e *executor) sendOutForNextRunUpdate(ctx context.Context, jIn *jobIn) {
	select {
	case e.jobUpdateNextRuns <- jIn.id:
	case <-ctx.Done():
		return
	}
}

// releaseDispatchSlot releases the limit-mode token owned by jIn. For
// dispatches created by the executor the token is carried on jIn.slot.
// A nil slot with LimitModeReschedule is the legacy shape used by tests
// (and by channels wired by hand): the token was placed in limiter by
// the caller, so take it back non-blockingly. Doing nothing when the
// channel is empty keeps the release idempotent.
func (e *executor) releaseDispatchSlot(jIn jobIn, limitMode LimitMode, limiter chan struct{}) {
	if jIn.slot != nil {
		jIn.slot.release()
		return
	}
	if limitMode == LimitModeReschedule && limiter != nil {
		select {
		case <-limiter:
		default:
		}
	}
}

// limitModeRunner is the worker goroutine spawned per limit-mode slot
// under WithLimitConcurrentJobs. Multiple runners share the same `in`
// channel (the limit-mode queue in scheduler.exec.limitMode), so the
// number of runners bounds concurrent execution across ALL jobs.
//
// Behavior by mode:
//   - LimitModeReschedule: a full queue causes the send in selectStart
//     to non-block via rescheduleLimiter (cap == limit); overflow runs
//     are dropped and the job is rescheduled at its next tick.
//   - LimitModeWait: sends block on the queue, so callers wait for a
//     slot rather than being dropped. See the LimitModeWait doc
//     warning about queue growth.
//
// Every exit path of a dispatch releases its slot and clears its
// singleton mark, so a panic or cancellation cannot permanently consume
// concurrency capacity or keep a job marked as running.
func (e *executor) limitModeRunner(runCtx context.Context, name string, in chan jobIn, wg *waitGroupWithMutex, limitMode LimitMode, rescheduleLimiter chan struct{}) {
	defer wg.Done()
	e.logger.Debug("gocron: limitModeRunner starting", "name", name)
	for {
		select {
		case <-runCtx.Done():
			e.logger.Debug("gocron: limitModeRunner shutting down", "name", name)
			return
		case jIn := <-in:
			if runCtx.Err() != nil {
				// This runner belongs to a run that has already been told to
				// stop. Never execute work, even work stamped with a newer
				// generation; just return the token and exit.
				e.releaseDispatchSlot(jIn, limitMode, rescheduleLimiter)
				return
			}
			if !e.belongsToCurrentRun(jIn) {
				// Work left over from an earlier run. Drop it without
				// writing any job state, but still give the token back.
				e.releaseDispatchSlot(jIn, limitMode, rescheduleLimiter)
				continue
			}
			e.handleLimitModeDispatch(runCtx, name, jIn, limitMode, rescheduleLimiter)
		}
	}
}

func (e *executor) handleLimitModeDispatch(runCtx context.Context, name string, jIn jobIn, limitMode LimitMode, rescheduleLimiter chan struct{}) {
	// The dispatch owns its token until this function returns; release it
	// exactly once no matter which path is taken.
	defer e.releaseDispatchSlot(jIn, limitMode, rescheduleLimiter)
	// A panic anywhere below must not retire this worker: that would
	// permanently shrink the concurrency limit and leak its slot.
	defer func() {
		if r := recover(); r != nil {
			e.logger.Error("gocron: limit mode run recovered from panic", "name", name, "recover", r)
		}
	}()

	select {
	case <-runCtx.Done():
		return
	default:
	}

	ctx, cancel := context.WithCancel(runCtx)
	j := requestJobCtx(ctx, jIn.id, e.jobOutRequest)
	cancel()
	if j == nil {
		return
	}
	if j.singletonMode {
		if !e.claimLimitModeSingleton(jIn.id) {
			// this job is already running, so don't run it
			// but instead reschedule it
			if jIn.shouldSendOut {
				select {
				case <-runCtx.Done():
				case <-j.ctx.Done():
				case e.jobsOutForRescheduling <- j.id:
				}
			}
			e.sendOutForNextRunUpdate(runCtx, &jIn)
			return
		}
		// Clear the mark on every exit path, including panics, so the job
		// can run again instead of looking perpetually in flight.
		defer e.releaseLimitModeSingleton(jIn.id)
	}
	e.runJobGuarded(runCtx, *j, jIn)
}

func (e *executor) claimLimitModeSingleton(id uuid.UUID) bool {
	if e.limitMode == nil {
		return true
	}
	e.limitMode.singletonJobsMu.Lock()
	defer e.limitMode.singletonJobsMu.Unlock()
	if e.limitMode.singletonJobs == nil {
		e.limitMode.singletonJobs = make(map[uuid.UUID]struct{})
	}
	if _, ok := e.limitMode.singletonJobs[id]; ok {
		return false
	}
	e.limitMode.singletonJobs[id] = struct{}{}
	return true
}

func (e *executor) releaseLimitModeSingleton(id uuid.UUID) {
	if e.limitMode == nil {
		return
	}
	e.limitMode.singletonJobsMu.Lock()
	delete(e.limitMode.singletonJobs, id)
	e.limitMode.singletonJobsMu.Unlock()
}

// singletonModeRunner is the worker goroutine spawned per job that has
// WithSingletonMode set. Unlike limitModeRunner, `in` is unique per
// job (owned by e.singletonRunners[jobID]), so the runner serializes
// runs of that ONE job while other jobs run freely.
//
// LimitModeReschedule drops overlapping ticks (job still executing);
// LimitModeWait queues them up to the channel's buffer
// (defaultSingletonQueueBuffer, see scheduler.go).
func (e *executor) singletonModeRunner(runCtx context.Context, name string, in chan jobIn, wg *waitGroupWithMutex, limitMode LimitMode, rescheduleLimiter chan struct{}) {
	defer wg.Done()
	e.logger.Debug("gocron: singletonModeRunner starting", "name", name)
	for {
		select {
		case <-runCtx.Done():
			e.logger.Debug("gocron: singletonModeRunner shutting down", "name", name)
			return
		case jIn := <-in:
			if runCtx.Err() != nil {
				// This runner belongs to a run that has already been told to
				// stop. Never execute work, even work stamped with a newer
				// generation; just return the token and exit.
				e.releaseDispatchSlot(jIn, limitMode, rescheduleLimiter)
				return
			}
			if !e.belongsToCurrentRun(jIn) {
				e.releaseDispatchSlot(jIn, limitMode, rescheduleLimiter)
				continue
			}
			e.handleSingletonDispatch(runCtx, name, jIn, limitMode, rescheduleLimiter)
		}
	}
}

func (e *executor) handleSingletonDispatch(runCtx context.Context, name string, jIn jobIn, limitMode LimitMode, rescheduleLimiter chan struct{}) {
	defer e.releaseDispatchSlot(jIn, limitMode, rescheduleLimiter)
	defer func() {
		if r := recover(); r != nil {
			e.logger.Error("gocron: singleton run recovered from panic", "name", name, "recover", r)
		}
	}()

	select {
	case <-runCtx.Done():
		return
	default:
	}

	ctx, cancel := context.WithCancel(runCtx)
	j := requestJobCtx(ctx, jIn.id, e.jobOutRequest)
	cancel()
	if j == nil {
		return
	}
	// need to set shouldSendOut = false here, as there is a duplicative call to sendOutForRescheduling
	// inside the runJob function that needs to be skipped. sendOutForRescheduling is previously called
	// when the job is sent to the singleton mode runner.
	// Exception: for intervalFromCompletion, we want rescheduling to happen AFTER job completion
	if !j.intervalFromCompletion {
		jIn.shouldSendOut = false
	}
	e.runJobGuarded(runCtx, *j, jIn)
}

// runAttempt tracks the externally visible facts of a single dispatch so
// that its result can be committed at most once. Concurrent paths and
// retries that observe the same dispatch must not each publish a
// completion: the first transition to settled wins.
type runAttempt struct {
	// startedAt is the run start time once it has been published to the
	// scheduler; zero until then.
	startedAt time.Time
	// settled is set when the completion notification for this dispatch
	// has been emitted (or deliberately suppressed because the executor
	// is stopping). It gates the single allowed final commit.
	settled bool
}

// runJobGuarded runs one dispatch and converts a panic escaping runJob
// into an explicit failure status instead of letting it retire the
// worker. The panic is reported through the same channels as any other
// failed run (error listener, monitor, logger); the half-finished run is
// never committed.
func (e *executor) runJobGuarded(runCtx context.Context, j internalJob, jIn jobIn) {
	attempt := &runAttempt{}
	defer func() {
		if r := recover(); r != nil {
			e.finishRunWithPanic(runCtx, j, jIn, attempt, r)
		}
	}()
	e.runJob(runCtx, j, jIn, attempt)
}

// finishRunWithPanic records an explicit failure for a run that panicked
// before it could commit. It intentionally does NOT emit a completion for
// a run that never committed: the previous lastRun/runCount snapshot is
// kept, so external observers never see a result that was not committed.
// It does reschedule an unsettled dispatch so a panic cannot also stop the
// job from ever running again. User callbacks are wrapped so a second
// panic in reporting cannot take the worker down.
func (e *executor) finishRunWithPanic(runCtx context.Context, j internalJob, jIn jobIn, attempt *runAttempt, recoverData any) {
	err := fmt.Errorf("%w from %v", ErrPanicRecovered, recoverData)
	e.logger.Error("gocron: job run recovered from panic", "job", j.name, "recover", recoverData)

	if !attempt.settled {
		// The dispatch had not reached its completion gate (for example
		// the panic came from a listener, a locker, or an
		// interval-from-completion task). Keep the run uncommitted, but
		// still report for rescheduling; sendOutForRescheduling is a
		// no-op when the regular path already reported.
		safeCall(func() { e.sendOutForRescheduling(runCtx, &jIn) })
	}

	safeCall(func() { _ = callJobFuncWithParams(j.afterJobRunsWithError, j.id, j.name, err) })
	safeCall(func() { e.incrementJobCounter(j, Fail) })

	// Close the timing snapshot only if the start was published; leaving
	// it open would make IsRunning report true forever. The run start
	// time itself is retained (the old snapshot is not replaced by a
	// completion).
	if !attempt.startedAt.IsZero() {
		endTime := e.clock.Now()
		safeCall(func() { e.recordJobTimingWithStatus(attempt.startedAt, endTime, j, Fail, err) })
		select {
		case e.jobTimingUpdateCh <- jobTimingUpdate{id: j.id, completedAt: endTime}:
		case <-runCtx.Done():
		}
		safeCall(func() {
			if e.scheduler != nil && e.scheduler.schedulerMonitor != nil {
				jobObj := e.scheduler.jobFromInternalJob(j)
				e.scheduler.notifyJobFailed(jobObj, err)
				e.scheduler.notifyJobExecutionTime(jobObj, endTime.Sub(attempt.startedAt))
			}
		})
	} else {
		safeCall(func() {
			if e.scheduler != nil && e.scheduler.schedulerMonitor != nil {
				e.scheduler.notifyJobFailed(e.scheduler.jobFromInternalJob(j), err)
			}
		})
	}
}

// safeCall runs fn and swallows a panic from user-supplied callbacks so
// failure reporting is best-effort and cannot re-panic the worker.
func safeCall(fn func()) {
	defer func() { _ = recover() }()
	fn()
}

// settleAttempt emits the completion notification for this dispatch if
// and only if it has not been emitted already. It returns true when this
// call was the one that committed the result, false for a duplicate or
// when the executor is stopping. This is the "only one result becomes the
// final commit" gate shared by the normal, skipped and
// interval-from-completion paths.
func (e *executor) settleAttempt(runCtx context.Context, j internalJob, attempt *runAttempt, skipped bool) bool {
	if attempt.settled {
		return false
	}
	attempt.settled = true
	select {
	case e.jobsOutCompleted <- jobOutCompleted{id: j.id, skipped: skipped}:
		return true
	case <-runCtx.Done():
		return false
	}
}

func (e *executor) runJob(runCtx context.Context, j internalJob, jIn jobIn, attempt *runAttempt) {
	if j.ctx == nil {
		return
	}
	select {
	case <-runCtx.Done():
		return
	case <-j.ctx.Done():
		return
	default:
	}

	if j.stopTimeReached(e.clock.Now()) {
		return
	}

	if e.elector != nil {
		if err := e.elector.IsLeader(j.ctx); err != nil {
			e.sendOutForRescheduling(runCtx, &jIn)
			e.incrementJobCounter(j, Skip)
			e.sendOutForNextRunUpdate(runCtx, &jIn)
			return
		}
	} else if !j.disabledLocker && j.locker != nil {
		lock, err := j.locker.Lock(j.ctx, j.name)
		if err != nil {
			// Event-listener signatures are enforced by the typed JobOption
			// factories (AfterLockError, BeforeJobRuns, etc.), so
			// callJobFuncWithParams cannot return ErrJobParameterMismatch here
			// in practice. We discard the error to keep listener execution
			// best-effort. This applies to every listener call in this file.
			_ = callJobFuncWithParams(j.afterLockError, j.id, j.name, err)
			e.sendOutForRescheduling(runCtx, &jIn)
			e.incrementJobCounter(j, Skip)
			e.sendOutForNextRunUpdate(runCtx, &jIn)
			return
		}
		defer func() { _ = lock.Unlock(context.WithoutCancel(j.ctx)) }()
	} else if !j.disabledLocker && e.locker != nil {
		lock, err := e.locker.Lock(j.ctx, j.name)
		if err != nil {
			_ = callJobFuncWithParams(j.afterLockError, j.id, j.name, err)
			e.sendOutForRescheduling(runCtx, &jIn)
			e.incrementJobCounter(j, Skip)
			e.sendOutForNextRunUpdate(runCtx, &jIn)
			return
		}
		defer func() { _ = lock.Unlock(context.WithoutCancel(j.ctx)) }()
	}

	_ = callJobFuncWithParams(j.beforeJobRuns, j.id, j.name)

	//  Notify job started
	actualStartTime := e.clock.Now()
	if e.scheduler != nil && e.scheduler.schedulerMonitor != nil {
		jobObj := e.scheduler.jobFromInternalJob(j)
		e.scheduler.notifyJobStarted(jobObj)
		// Notify scheduling delay if job had a scheduled time
		if len(j.nextScheduled) > 0 {
			scheduled := scheduledTimeForRun(j.nextScheduled, actualStartTime)
			e.scheduler.notifyJobSchedulingDelay(jobObj, scheduled, actualStartTime)
		}
	}

	err := callJobFuncWithParams(j.beforeJobRunsSkipIfBeforeFuncErrors, j.id, j.name)
	if err != nil {
		e.sendOutForRescheduling(runCtx, &jIn)
		e.settleAttempt(runCtx, j, attempt, true)
		// Notify job failed (before actual run)
		if e.scheduler != nil && e.scheduler.schedulerMonitor != nil {
			e.scheduler.notifyJobFailed(e.scheduler.jobFromInternalJob(j), err)
		}
		return
	}

	// Notify job running
	if e.scheduler != nil && e.scheduler.schedulerMonitor != nil {
		e.scheduler.notifyJobRunning(e.scheduler.jobFromInternalJob(j))
	}

	// For intervalFromCompletion, we need to reschedule AFTER the job completes,
	// not before. For regular jobs, we reschedule before execution (existing behavior).
	if !j.intervalFromCompletion {
		e.sendOutForRescheduling(runCtx, &jIn)
		e.settleAttempt(runCtx, j, attempt, false)
	}

	startTime := e.clock.Now()
	attempt.startedAt = startTime
	select {
	case e.jobTimingUpdateCh <- jobTimingUpdate{id: j.id, startedAt: startTime}:
	case <-runCtx.Done():
	}
	if j.afterJobRunsWithPanic != nil {
		err = e.callJobWithRecover(j)
	} else {
		err = callJobFuncWithParams(j.function, j.parameters...)
	}
	e.recordJobTiming(startTime, e.clock.Now(), j)
	if err != nil {
		_ = callJobFuncWithParams(j.afterJobRunsWithError, j.id, j.name, err)
		e.incrementJobCounter(j, Fail)
		endTime := e.clock.Now()
		e.recordJobTimingWithStatus(startTime, endTime, j, Fail, err)
		select {
		case e.jobTimingUpdateCh <- jobTimingUpdate{id: j.id, completedAt: endTime}:
		case <-runCtx.Done():
		}
		// Notify job failed
		if e.scheduler != nil && e.scheduler.schedulerMonitor != nil {
			jobObj := e.scheduler.jobFromInternalJob(j)
			e.scheduler.notifyJobFailed(jobObj, err)
			e.scheduler.notifyJobExecutionTime(jobObj, endTime.Sub(startTime))
		}
	} else {
		_ = callJobFuncWithParams(j.afterJobRuns, j.id, j.name)
		e.incrementJobCounter(j, Success)
		endTime := e.clock.Now()
		e.recordJobTimingWithStatus(startTime, endTime, j, Success, nil)
		select {
		case e.jobTimingUpdateCh <- jobTimingUpdate{id: j.id, completedAt: endTime}:
		case <-runCtx.Done():
		}
		// Notify job completed
		if e.scheduler != nil && e.scheduler.schedulerMonitor != nil {
			jobObj := e.scheduler.jobFromInternalJob(j)
			e.scheduler.notifyJobCompleted(jobObj)
			e.scheduler.notifyJobExecutionTime(jobObj, endTime.Sub(startTime))
		}
	}

	// For intervalFromCompletion, reschedule AFTER the job completes
	if j.intervalFromCompletion {
		e.settleAttempt(runCtx, j, attempt, false)
		e.sendOutForRescheduling(runCtx, &jIn)
	}
}

func (e *executor) callJobWithRecover(j internalJob) (err error) {
	defer func() {
		if recoverData := recover(); recoverData != nil {
			_ = callJobFuncWithParams(j.afterJobRunsWithPanic, j.id, j.name, recoverData)

			// if panic is occurred, we should return an error
			err = fmt.Errorf("%w from %v", ErrPanicRecovered, recoverData)
		}
	}()

	return callJobFuncWithParams(j.function, j.parameters...)
}

func (e *executor) recordJobTiming(start time.Time, end time.Time, j internalJob) {
	if e.monitor != nil {
		e.monitor.RecordJobTiming(start, end, j.id, j.name, j.tags)
	}
}

func (e *executor) recordJobTimingWithStatus(start time.Time, end time.Time, j internalJob, status JobStatus, err error) {
	if e.monitorStatus != nil {
		e.monitorStatus.RecordJobTimingWithStatus(start, end, j.id, j.name, j.tags, status, err)
	}
}

func (e *executor) incrementJobCounter(j internalJob, status JobStatus) {
	if e.monitor != nil {
		e.monitor.IncrementJob(j.id, j.name, j.tags, status)
	}
}

func (e *executor) stop(standardJobsWg, singletonJobsWg, limitModeJobsWg *waitGroupWithMutex) {
	e.stopOnce.Do(func() {
		e.logger.Debug("gocron: stopping executor")
		// we've been asked to stop. This is either because the scheduler has been told
		// to stop all jobs or the scheduler has been asked to completely shutdown.
		//
		// cancel tells all the functions to stop their work and send in a done response
		e.cancel()

		// the wait for job channels are used to report back whether we successfully waited
		// for all jobs to complete or if we hit the configured timeout.
		waitForJobs := make(chan struct{}, 1)
		waitForSingletons := make(chan struct{}, 1)
		waitForLimitMode := make(chan struct{}, 1)

		// the waiter context is used to cancel the functions waiting on jobs.
		// this is done to avoid goroutine leaks.
		waiterCtx, waiterCancel := context.WithCancel(context.Background())

		// wait for standard jobs to complete
		go func() {
			e.logger.Debug("gocron: waiting for standard jobs to complete")
			go func() {
				// this is done in a separate goroutine, so we aren't
				// blocked by the WaitGroup's Wait call in the event
				// that the waiter context is cancelled.
				// This particular goroutine could leak in the event that
				// some long-running standard job doesn't complete.
				standardJobsWg.Wait()
				e.logger.Debug("gocron: standard jobs completed")
				waitForJobs <- struct{}{}
			}()
			<-waiterCtx.Done()
		}()

		// wait for per job singleton limit mode runner jobs to complete
		go func() {
			e.logger.Debug("gocron: waiting for singleton jobs to complete")
			go func() {
				singletonJobsWg.Wait()
				e.logger.Debug("gocron: singleton jobs completed")
				waitForSingletons <- struct{}{}
			}()
			<-waiterCtx.Done()
		}()

		// wait for limit mode runners to complete
		go func() {
			e.logger.Debug("gocron: waiting for limit mode jobs to complete")
			go func() {
				limitModeJobsWg.Wait()
				e.logger.Debug("gocron: limitMode jobs completed")
				waitForLimitMode <- struct{}{}
			}()
			<-waiterCtx.Done()
		}()

		// now either wait for all the jobs to complete,
		// or hit the timeout. Uses the executor's clock so fake clocks
		// in tests continue to work, and blocks on the select (no busy-wait).
		var count int
		timer := e.clock.NewTimer(e.stopTimeout)
		timedOut := false
		for !timedOut && count < 3 {
			select {
			case <-waitForJobs:
				count++
			case <-waitForSingletons:
				count++
			case <-waitForLimitMode:
				count++
			case <-timer.Chan():
				timedOut = true
			}
		}
		timer.Stop()

		// Reset the limit-mode start flag before reporting completion, so
		// a scheduler that calls Start as soon as it observes e.done always
		// sees a clean state. Reporting first would race the next start's
		// read of started and could leave the runners unstarted.
		if e.limitMode != nil {
			e.limitMode.started = false
		}

		if count < 3 {
			e.done <- ErrStopJobsTimedOut
			e.logger.Debug("gocron: executor stopped - timed out")
		} else {
			e.done <- nil
			e.logger.Debug("gocron: executor stopped")
		}
		waiterCancel()
	})
}
