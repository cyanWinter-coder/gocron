package gocron

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSchedulerLifecycle_StaleTimerDoesNotRunAfterRestart covers the original
// defect: a timer that fired while the scheduler was stopped could still
// launch a job against the executor created by a later Start. Each dispatch
// is stamped with the Start generation's epoch, and the executor drops any
// job carrying a stale epoch.
func TestSchedulerLifecycle_StaleTimerDoesNotRunAfterRestart(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	clock := clockwork.NewFakeClock()
	s, err := NewScheduler(WithClock(clock))
	require.NoError(t, err)

	var runs atomic.Int32
	_, err = s.NewJob(
		DurationJob(10*time.Minute),
		NewTask(func() { runs.Add(1) }),
	)
	require.NoError(t, err)

	s.Start()
	waitCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.NoError(t, clock.BlockUntilContext(waitCtx, 1))
	clock.Advance(10 * time.Minute)
	require.Eventually(t, func() bool { return runs.Load() == 1 }, time.Second, 5*time.Millisecond)

	require.NoError(t, s.StopJobs())

	// Fire the timer armed for the next 10m tick while the scheduler is fully
	// stopped. Its delivery goroutine blocks on jobsIn, which has no receiver.
	clock.Advance(10 * time.Minute)
	time.Sleep(50 * time.Millisecond)

	// Restart then stop again. The lingering stopped-generation delivery must
	// be rejected on receipt, never launched.
	s.Start()
	require.NoError(t, s.StopJobs())
	time.Sleep(100 * time.Millisecond)

	require.LessOrEqual(t, runs.Load(), int32(1),
		"a stopped-generation timer launched a job after restart")

	require.NoError(t, s.Shutdown())
}

// TestSchedulerLifecycle_QueuedJobsDroppedOnStop verifies that jobs waiting in
// a LimitModeWait queue when StopJobs runs do not execute after a later
// Start. Pending work is confined to the stopped generation and dropped via
// the queue drain plus the executor's epoch check; the registered jobs stay
// intact and readable.
func TestSchedulerLifecycle_QueuedJobsDroppedOnStop(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	clock := clockwork.NewFakeClock()
	s, err := NewScheduler(WithClock(clock), WithLimitConcurrentJobs(1, LimitModeWait))
	require.NoError(t, err)

	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var runs atomic.Int32

	// The blocker honors its job context so StopJobs cancels it and the
	// executor winds down without the test having to drive the fake clock's
	// stop-timeout timer.
	task := func(jobCtx context.Context) {
		runs.Add(1)
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-jobCtx.Done():
		}
	}

	// All jobs are long-period and NOT start-immediate; every run is forced via
	// RunNow, so a restart can never legitimately fire one. That isolates
	// "queued work from a stopped generation" as the only extra-run source.
	jobs := make([]Job, 0, 3)
	for range 3 {
		j, err := s.NewJob(DurationJob(time.Hour), NewTask(task))
		require.NoError(t, err)
		jobs = append(jobs, j)
	}

	s.Start()
	require.NoError(t, jobs[0].RunNow())
	<-started // first job occupies the single limit slot
	for _, j := range jobs[1:] {
		require.NoError(t, j.RunNow())
	}
	require.Eventually(t, func() bool { return s.JobsWaitingInQueue() == 2 }, time.Second, 5*time.Millisecond)

	require.NoError(t, s.StopJobs())
	close(release) // let the running job finish if it has not already

	// Registered jobs survive the stop unchanged, even though their queued
	// runs were discarded.
	assert.Len(t, s.Jobs(), 3)

	s.Start()
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, int32(1), runs.Load(), "queued jobs from the stopped epoch ran after restart")
	assert.Zero(t, s.JobsWaitingInQueue())

	require.NoError(t, s.Shutdown())
}

// TestSchedulerLifecycle_RepeatedStartStopIsIdempotent drives many
// Start/StopJobs cycles through the same scheduler. Each transition must
// settle cleanly: duplicate Starts arm no extra generation, duplicate Stops do
// not re-run teardown, and no goroutine leaks.
func TestSchedulerLifecycle_RepeatedStartStopIsIdempotent(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	s := newTestScheduler(t)
	var runs atomic.Int32
	_, err := s.NewJob(
		DurationJob(50*time.Millisecond),
		NewTask(func() { runs.Add(1) }),
	)
	require.NoError(t, err)

	for range 5 {
		s.Start()
		s.Start() // duplicate must be a no-op
		require.Eventually(t, func() bool { return runs.Load() > 0 }, time.Second, 5*time.Millisecond)
		require.NoError(t, s.StopJobs())
		require.NoError(t, s.StopJobs()) // duplicate must not error or re-teardown
	}

	require.NoError(t, s.Shutdown())
	// Shutdown is terminal and idempotent.
	require.NoError(t, s.Shutdown())
}

// TestSchedulerLifecycle_MonitorTracksStateTransitions binds the scheduler's
// lifecycle decisions to the SchedulerMonitor: every Start emits exactly one
// SchedulerStarted, every StopJobs emits one SchedulerStopped, and the final
// Shutdown emits one SchedulerShutdown, with no cross-module divergence.
func TestSchedulerLifecycle_MonitorTracksStateTransitions(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	monitor := newTestSchedulerMonitor()
	s := newTestScheduler(t, WithSchedulerMonitor(monitor))

	_, err := s.NewJob(DurationJob(time.Hour), NewTask(func() {}))
	require.NoError(t, err)

	for range 3 {
		s.Start()
		require.NoError(t, s.StopJobs())
	}

	require.Eventually(t, func() bool { return monitor.getStartedCount() == 3 }, time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool { return monitor.stoppedCount.Load() == 3 }, time.Second, 5*time.Millisecond)
	require.Zero(t, monitor.getShutdownCount())

	require.NoError(t, s.Shutdown())
	require.Eventually(t, func() bool { return monitor.getShutdownCount() == 1 }, time.Second, 5*time.Millisecond)
	// The final Shutdown finds the scheduler already stopped (the last
	// StopJobs already transitioned it and emitted SchedulerStopped), so it
	// does not emit a duplicate SchedulerStopped: three StopJobs map to three
	// Stopped events, and Shutdown adds one Shutdown event.
	assert.Equal(t, int64(3), monitor.stoppedCount.Load())
}

// TestSchedulerLifecycle_ShutdownWithoutStartDoesNotBlock ensures the terminal
// path shares a single end state: a scheduler that never started returns from
// Shutdown promptly and emits no start/shutdown monitor events.
func TestSchedulerLifecycle_ShutdownWithoutStartDoesNotBlock(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	monitor := newTestSchedulerMonitor()
	s := newTestScheduler(t, WithSchedulerMonitor(monitor))
	_, err := s.NewJob(DurationJob(time.Hour), NewTask(func() {}))
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() { done <- s.Shutdown() }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown blocked even though the scheduler never started")
	}

	assert.Zero(t, monitor.getStartedCount())
	assert.Zero(t, monitor.getShutdownCount())
}
