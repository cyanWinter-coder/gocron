package gocron

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
)

type observedDoneContext struct {
	context.Context

	observed chan struct{}
	once     sync.Once
}

func (c *observedDoneContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.observed) })
	return c.Context.Done()
}

func TestExecutor_LimitModeRunnerCancellation(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	tests := []struct {
		name           string
		cancelExecutor bool
		cancelJob      bool
	}{
		{"job cancellation", false, true},
		{"executor cancellation", true, false},
		{"normal rescheduling", false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			jobCtx, cancelJob := context.WithCancel(context.Background())
			defer cancelJob()
			observed := make(chan struct{})
			j := internalJob{
				id:            uuid.New(),
				ctx:           &observedDoneContext{Context: jobCtx, observed: observed},
				singletonMode: true,
			}
			in := make(chan jobIn)
			limiter := make(chan struct{}, 1)
			limiter <- struct{}{}
			e := executor{
				ctx:                    ctx,
				clock:                  clockwork.NewRealClock(),
				logger:                 noOpLogger{},
				jobOutRequest:          make(chan *jobOutRequest),
				jobsOutForRescheduling: make(chan uuid.UUID),
				jobUpdateNextRuns:      make(chan uuid.UUID, 1),
				jobsOutCompleted:       make(chan jobOutCompleted, 1),
				jobTimingUpdateCh:      make(chan jobTimingUpdate, 2),
				limitMode: &limitModeConfig{
					singletonJobs: map[uuid.UUID]struct{}{j.id: {}},
				},
			}
			wg := &waitGroupWithMutex{}
			wg.Add(1)
			exited := make(chan struct{})
			go func() {
				e.limitModeRunner(ctx, "test", in, wg, LimitModeReschedule, limiter)
				close(exited)
			}()
			defer func() {
				cancel()
				<-exited
			}()

			in <- jobIn{id: j.id, shouldSendOut: true}
			request := <-e.jobOutRequest
			request.outChan <- j
			// Wait until the duplicate singleton reaches the rescheduling select.
			<-observed
			if tt.cancelExecutor {
				cancel()
			} else {
				if tt.cancelJob {
					cancelJob()
				} else {
					require.Equal(t, j.id, <-e.jobsOutForRescheduling)
				}
				next := internalJob{id: uuid.New(), ctx: context.Background()}
				ran := make(chan struct{})
				next.function = func() { close(ran) }
				select {
				case in <- jobIn{id: next.id}:
				case <-exited:
					t.Fatal("canceling one job retired the shared runner")
				case <-time.After(time.Second):
					t.Fatal("runner did not accept another job")
				}
				require.Empty(t, limiter, "skipped job retained its limiter slot")
				limiter <- struct{}{}
				request = <-e.jobOutRequest
				request.outChan <- next
				select {
				case <-ran:
				case <-time.After(time.Second):
					t.Fatal("runner did not execute another job")
				}
				cancel()
			}
			<-exited
			waited := make(chan struct{})
			go func() {
				wg.Wait()
				close(waited)
			}()
			select {
			case <-waited:
			case <-time.After(time.Second):
				t.Fatal("runner exited without completing its wait group")
			}
			require.Empty(t, limiter, "runner exited without releasing its limiter slot")
		})
	}
}

// newRunnerTestExecutor builds an executor suitable for driving a runner
// directly, wired to buffered channels so the runner's outbound sends do
// not block the test.
func newRunnerTestExecutor(ctx context.Context) *executor {
	return &executor{
		ctx:                    ctx,
		clock:                  clockwork.NewRealClock(),
		logger:                 noOpLogger{},
		jobOutRequest:          make(chan *jobOutRequest),
		jobsOutForRescheduling: make(chan uuid.UUID, 4),
		jobUpdateNextRuns:      make(chan uuid.UUID, 4),
		jobsOutCompleted:       make(chan jobOutCompleted, 4),
		jobTimingUpdateCh:      make(chan jobTimingUpdate, 4),
		limitMode:              &limitModeConfig{singletonJobs: map[uuid.UUID]struct{}{}},
	}
}

// TestExecutor_PanicReleasesLimitSlot asserts that a job whose task panics
// without an AfterJobRunsWithPanic handler does not leak the limit-mode
// reschedule slot or retire the worker: the slot token is returned, the
// worker keeps accepting work, and the wait group is completed.
func TestExecutor_PanicReleasesLimitSlot(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	j := internalJob{id: uuid.New(), ctx: context.Background()}
	j.function = func() { panic("boom") }

	in := make(chan jobIn)
	limiter := make(chan struct{}, 1)
	e := newRunnerTestExecutor(ctx)

	wg := &waitGroupWithMutex{}
	wg.Add(1)
	exited := make(chan struct{})
	go func() {
		e.limitModeRunner(ctx, "panic", in, wg, LimitModeReschedule, limiter)
		close(exited)
	}()

	in <- jobIn{id: j.id}
	request := <-e.jobOutRequest
	request.outChan <- j

	// The panic is recovered; the token the producer placed must come back.
	require.Eventually(t, func() bool { return len(limiter) == 0 }, time.Second, 5*time.Millisecond,
		"panic leaked the limit-mode reschedule slot")

	// The worker must still be usable.
	ran := make(chan struct{})
	ok := internalJob{id: uuid.New(), ctx: context.Background()}
	ok.function = func() { close(ran) }
	select {
	case in <- jobIn{id: ok.id}:
	case <-time.After(time.Second):
		t.Fatal("runner stopped accepting work after a panic")
	}
	request = <-e.jobOutRequest
	request.outChan <- ok
	select {
	case <-ran:
	case <-time.After(time.Second):
		t.Fatal("runner did not execute after recovering from a panic")
	}

	cancel()
	<-exited
	waited := make(chan struct{})
	go func() {
		wg.Wait()
		close(waited)
	}()
	select {
	case <-waited:
	case <-time.After(time.Second):
		t.Fatal("runner exited without completing its wait group")
	}
}

// TestExecutor_PanicClearsSingletonMark asserts that a panic in a job
// running under both limit mode and singleton mode clears the "already
// running" mark, so the job is not considered in flight forever.
func TestExecutor_PanicClearsSingletonMark(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	j := internalJob{id: uuid.New(), ctx: context.Background(), singletonMode: true}
	j.function = func() { panic("boom") }

	in := make(chan jobIn)
	e := newRunnerTestExecutor(ctx)
	wg := &waitGroupWithMutex{}
	wg.Add(1)
	exited := make(chan struct{})
	go func() {
		e.limitModeRunner(ctx, "panic-singleton", in, wg, LimitModeWait, nil)
		close(exited)
	}()

	in <- jobIn{id: j.id}
	request := <-e.jobOutRequest
	request.outChan <- j

	require.Eventually(t, func() bool {
		e.limitMode.singletonJobsMu.Lock()
		defer e.limitMode.singletonJobsMu.Unlock()
		_, running := e.limitMode.singletonJobs[j.id]
		return !running
	}, time.Second, 5*time.Millisecond, "panic left the singleton job marked as running")

	cancel()
	<-exited
}

// TestExecutor_PanicKeepsOldSnapshot asserts that a panic during a run
// does not publish a completion for the uncommitted run: the scheduler's
// run count is not advanced and no jobsOutCompleted is emitted for a
// regular (non-interval-from-completion) job whose panic escapes the
// completion gate.
func TestExecutor_PanicKeepsOldSnapshot(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	j := internalJob{id: uuid.New(), ctx: context.Background()}
	// The panic happens before the task runs, in a listener, i.e. before
	// the completion gate is reached.
	j.beforeJobRuns = func(uuid.UUID, string) { panic("listener boom") }
	j.function = func() { t.Error("task should not run") }

	e := newRunnerTestExecutor(ctx)
	e.runJobGuarded(ctx, j, jobIn{id: j.id})

	require.Empty(t, e.jobsOutCompleted, "uncommitted run must not publish a completion")
}

// TestExecutor_StaleDispatchDropped asserts that work stamped with an
// older executor generation is never executed after a restart, and that
// the slot it owned is still released.
func TestExecutor_StaleDispatchDropped(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e := newRunnerTestExecutor(ctx)
	e.generation = 2

	var ran atomic.Bool
	j := internalJob{id: uuid.New(), ctx: context.Background()}
	j.function = func() { ran.Store(true) }

	in := make(chan jobIn)
	limiter := make(chan struct{}, 1)
	slot, ok := acquireLimitSlot(limiter)
	require.True(t, ok)

	wg := &waitGroupWithMutex{}
	wg.Add(1)
	exited := make(chan struct{})
	go func() {
		e.limitModeRunner(ctx, "stale", in, wg, LimitModeReschedule, limiter)
		close(exited)
	}()

	// Generation 1 is stale; the runner must drop it without touching the
	// job or leaving the token held.
	in <- jobIn{id: j.id, run: 1, slot: slot}
	require.Eventually(t, func() bool { return len(limiter) == 0 }, time.Second, 5*time.Millisecond,
		"stale dispatch retained its slot")
	require.False(t, ran.Load(), "stale dispatch must not execute")

	cancel()
	<-exited
}

// TestExecutor_SettleAttemptCommitsOnce asserts the single-commit gate:
// a second settle for the same attempt is a no-op, so concurrent paths or
// retries cannot publish two completions for one dispatch.
func TestExecutor_SettleAttemptCommitsOnce(t *testing.T) {
	e := newRunnerTestExecutor(context.Background())
	j := internalJob{id: uuid.New()}
	attempt := &runAttempt{}

	require.True(t, e.settleAttempt(context.Background(), j, attempt, false))
	require.False(t, e.settleAttempt(context.Background(), j, attempt, false))
	require.False(t, e.settleAttempt(context.Background(), j, attempt, true))
	require.Len(t, e.jobsOutCompleted, 1, "only one completion may be committed")
}

// TestScheduler_PanicDoesNotLeakConcurrencySlot is the end-to-end
// counterpart of TestExecutor_PanicReleasesLimitSlot: after a job panics
// with no AfterJobRunsWithPanic handler, the scheduler must keep running
// other jobs in every limit mode instead of silently leaving a slot held.
func TestScheduler_PanicDoesNotLeakConcurrencySlot(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	modes := []struct {
		name         string
		schedulerOpt []SchedulerOption
		jobOpt       []JobOption
	}{
		{name: "limit reschedule", schedulerOpt: []SchedulerOption{WithLimitConcurrentJobs(1, LimitModeReschedule)}},
		{name: "limit wait", schedulerOpt: []SchedulerOption{WithLimitConcurrentJobs(1, LimitModeWait)}},
		{name: "singleton reschedule", jobOpt: []JobOption{WithSingletonMode(LimitModeReschedule)}},
		{name: "singleton wait", jobOpt: []JobOption{WithSingletonMode(LimitModeWait)}},
	}
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			s := newTestScheduler(t, mode.schedulerOpt...)

			panicked := make(chan struct{}, 1)
			_, err := s.NewJob(
				DurationJob(10*time.Millisecond),
				NewTask(func() { panic("boom") }),
				append([]JobOption{WithStartAt(WithStartImmediately())}, mode.jobOpt...)...,
			)
			require.NoError(t, err)

			healthyRuns := make(chan struct{}, 8)
			_, err = s.NewJob(
				DurationJob(10*time.Millisecond),
				NewTask(func() {
					select {
					case panicked <- struct{}{}:
					default:
					}
					select {
					case healthyRuns <- struct{}{}:
					default:
					}
				}),
				append([]JobOption{WithStartAt(WithStartImmediately())}, mode.jobOpt...)...,
			)
			require.NoError(t, err)

			s.Start()
			require.Eventually(t, func() bool {
				select {
				case <-panicked:
					return true
				default:
					return false
				}
			}, 3*time.Second, 5*time.Millisecond, "job did not run")

			// Drain anything already buffered, then require fresh healthy
			// runs after the panic. A leaked slot would starve this.
			for len(healthyRuns) > 0 {
				<-healthyRuns
			}
			require.Eventually(t, func() bool { return len(healthyRuns) > 0 },
				3*time.Second, 5*time.Millisecond,
				"concurrency slot was not released after a panic")

			require.NoError(t, s.Shutdown())
		})
	}
}

// TestExecutor_DrainStaleLimitQueueReleasesSlots asserts the restart
// cleanup path: entries left in the limit-mode queue by a previous run
// are discarded and their slots returned before new work is accepted.
func TestExecutor_DrainStaleLimitQueueReleasesSlots(t *testing.T) {
	e := newRunnerTestExecutor(context.Background())
	e.limitMode.in = make(chan jobIn, 4)
	limiter := make(chan struct{}, 2)

	for range 2 {
		slot, ok := acquireLimitSlot(limiter)
		require.True(t, ok)
		e.limitMode.in <- jobIn{id: uuid.New(), run: 1, slot: slot}
	}
	require.Len(t, limiter, 2)

	e.drainStaleLimitQueue()

	require.Empty(t, e.limitMode.in, "stale queue entries should be drained")
	require.Empty(t, limiter, "drained entries should release their slots")
}

// TestExecutor_StaleDispatchReleasesLegacySlot covers work created without
// an owned slot (the legacy shape): a stale dispatch must still hand the
// token back so capacity is not lost across a restart.
func TestExecutor_StaleDispatchReleasesLegacySlot(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e := newRunnerTestExecutor(ctx)
	e.generation = 2

	in := make(chan jobIn)
	limiter := make(chan struct{}, 1)
	limiter <- struct{}{}

	wg := &waitGroupWithMutex{}
	wg.Add(1)
	exited := make(chan struct{})
	go func() {
		e.limitModeRunner(ctx, "legacy-stale", in, wg, LimitModeReschedule, limiter)
		close(exited)
	}()

	in <- jobIn{id: uuid.New(), run: 1}
	require.Eventually(t, func() bool { return len(limiter) == 0 }, time.Second, 5*time.Millisecond,
		"stale legacy dispatch retained its slot")

	cancel()
	<-exited
}

// TestScheduler_PanicWithoutHandlerReportsFailure asserts that a job panic
// without an AfterJobRunsWithPanic handler still yields an explicit
// failure (the error listener sees ErrPanicRecovered, the monitor records
// a failure) instead of crashing a worker.
func TestScheduler_PanicWithoutHandlerReportsFailure(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	s := newTestScheduler(t)

	failures := make(chan error, 4)
	_, err := s.NewJob(
		DurationJob(10*time.Millisecond),
		NewTask(func() { panic("kaboom") }),
		WithStartAt(WithStartImmediately()),
		WithEventListeners(AfterJobRunsWithError(func(_ uuid.UUID, _ string, err error) {
			failures <- err
		})),
	)
	require.NoError(t, err)

	s.Start()
	select {
	case err := <-failures:
		require.ErrorIs(t, err, ErrPanicRecovered)
	case <-time.After(3 * time.Second):
		t.Fatal("panic was not surfaced as an error")
	}
	require.NoError(t, s.Shutdown())
}
