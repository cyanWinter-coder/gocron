package gocron

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeMutableClock is a deterministic clockwork.Clock whose time moves only
// when a test tells it to. Unlike clockwork.FakeClock (Advance is
// forward-only), shift() moves in either direction, modelling an ntp step or
// a manual clock change. Timers and tickers are tracked by an absolute
// firing instant in the clock's own time, so a shift changes when an
// already-armed timer fires:
//
//   - a forward shift moves pending timers closer to (or past) firing,
//     reproducing missed ticks after sleep/wake or a forward ntp sync;
//   - a backward shift defers pending timers without re-firing them.
//
// All scheduling is driven off the fake time alone; real wall-clock time is
// never consulted, so a test observes nothing but the jumps it performs.
type fakeMutableClock struct {
	mu      sync.Mutex
	now     time.Time
	timers  map[*fakeMutableTimer]struct{}
	tickers map[*fakeMutableTicker]struct{}
}

// Compile-time guarantees that the test doubles satisfy the clockwork
// contracts the scheduler depends on.
var (
	_ clockwork.Clock  = (*fakeMutableClock)(nil)
	_ clockwork.Timer  = (*fakeMutableTimer)(nil)
	_ clockwork.Ticker = (*fakeMutableTicker)(nil)
)

func newFakeMutableClock(start time.Time) *fakeMutableClock {
	return &fakeMutableClock{
		now:     start,
		timers:  make(map[*fakeMutableTimer]struct{}),
		tickers: make(map[*fakeMutableTicker]struct{}),
	}
}

func (c *fakeMutableClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeMutableClock) Since(t time.Time) time.Duration { return c.Now().Sub(t) }
func (c *fakeMutableClock) Until(t time.Time) time.Duration { return t.Sub(c.Now()) }

func (c *fakeMutableClock) Sleep(d time.Duration) { <-c.NewTimer(d).Chan() }
func (c *fakeMutableClock) After(d time.Duration) <-chan time.Time {
	return c.NewTimer(d).Chan()
}

// advance moves fake time forward by d (d must be non-negative) and fires
// every timer/ticker whose deadline the move reaches. Expiring callbacks run
// on their own goroutine, mirroring clockwork's AfterFunc semantics.
func (c *fakeMutableClock) advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	now := c.now
	var dueTimers []*fakeMutableTimer
	for t := range c.timers {
		if !t.fireAt.After(now) {
			dueTimers = append(dueTimers, t)
		}
	}
	var dueTickers []*fakeMutableTicker
	for tk := range c.tickers {
		if !tk.next.After(now) {
			dueTickers = append(dueTickers, tk)
		}
	}
	c.mu.Unlock()

	for _, t := range dueTimers {
		t.expire(now)
	}
	for _, tk := range dueTickers {
		tk.expire(now)
	}
}

// shift applies a signed offset to fake time and then re-evaluates timers:
// a forward shift may make pending timers due, a backward shift makes none
// due (timers are not re-fired by moving time backwards).
func (c *fakeMutableClock) shift(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	now := c.now
	var due []*fakeMutableTimer
	if d > 0 {
		for t := range c.timers {
			if !t.fireAt.After(now) {
				due = append(due, t)
			}
		}
	}
	c.mu.Unlock()
	for _, t := range due {
		t.expire(now)
	}
}

type fakeMutableTimer struct {
	clock   *fakeMutableClock
	mu      sync.Mutex
	fireAt  time.Time
	afterFn func()
	ch      chan time.Time
	stopped atomic.Bool
}

func (c *fakeMutableClock) NewTimer(d time.Duration) clockwork.Timer {
	return c.newTimer(d, nil)
}

func (c *fakeMutableClock) AfterFunc(d time.Duration, f func()) clockwork.Timer {
	return c.newTimer(d, f)
}

func (c *fakeMutableClock) newTimer(d time.Duration, f func()) *fakeMutableTimer {
	c.mu.Lock()
	t := &fakeMutableTimer{
		clock:   c,
		fireAt:  c.now.Add(d),
		afterFn: f,
		ch:      make(chan time.Time, 1),
	}
	c.timers[t] = struct{}{}
	c.mu.Unlock()
	return t
}

func (t *fakeMutableTimer) expire(now time.Time) {
	t.mu.Lock()
	if t.stopped.Load() {
		t.mu.Unlock()
		return
	}
	fn := t.afterFn
	t.mu.Unlock()

	// Remove from the clock exactly once; a timer that already fired or was
	// stopped cannot be re-fired by a later advance/shift.
	t.clock.removeTimer(t)
	if fn != nil {
		go fn()
		return
	}
	select {
	case t.ch <- now:
	default:
	}
}

func (c *fakeMutableClock) removeTimer(t *fakeMutableTimer) {
	c.mu.Lock()
	delete(c.timers, t)
	c.mu.Unlock()
}

func (t *fakeMutableTimer) Chan() <-chan time.Time { return t.ch }

func (t *fakeMutableTimer) Reset(d time.Duration) bool {
	if t.stopped.Load() {
		return false
	}
	t.clock.mu.Lock()
	wasPending := !t.fireAt.After(t.clock.now)
	t.fireAt = t.clock.now.Add(d)
	t.clock.timers[t] = struct{}{}
	t.clock.mu.Unlock()
	return wasPending
}

func (t *fakeMutableTimer) Stop() bool {
	if t.stopped.Swap(true) {
		return false
	}
	t.clock.removeTimer(t)
	return true
}

type fakeMutableTicker struct {
	clock  *fakeMutableClock
	period time.Duration
	next   time.Time
	ch     chan time.Time
	stop   chan struct{}
	once   sync.Once
}

func (c *fakeMutableClock) NewTicker(d time.Duration) clockwork.Ticker {
	c.mu.Lock()
	tk := &fakeMutableTicker{
		clock:  c,
		period: d,
		next:   c.now.Add(d),
		ch:     make(chan time.Time, 1),
		stop:   make(chan struct{}),
	}
	c.tickers[tk] = struct{}{}
	c.mu.Unlock()
	return tk
}

func (tk *fakeMutableTicker) expire(now time.Time) {
	select {
	case <-tk.stop:
		return
	default:
	}
	select {
	case tk.ch <- now:
	default:
	}
	tk.clock.mu.Lock()
	// Roll forward to the next tick strictly after now, covering intervals
	// the clock skipped over in a single jump.
	for !tk.next.After(now) {
		tk.next = tk.next.Add(tk.period)
	}
	tk.clock.mu.Unlock()
}

func (tk *fakeMutableTicker) Chan() <-chan time.Time { return tk.ch }

func (tk *fakeMutableTicker) Reset(d time.Duration) {
	tk.clock.mu.Lock()
	tk.period = d
	tk.next = tk.clock.now.Add(d)
	tk.clock.mu.Unlock()
}

func (tk *fakeMutableTicker) Stop() {
	tk.once.Do(func() {
		close(tk.stop)
		tk.clock.mu.Lock()
		delete(tk.clock.tickers, tk)
		tk.clock.mu.Unlock()
	})
}

// waitFor blocks until cond() reports true or the real-time deadline
// elapses. Real time is used only as a patience bound for the scheduler's
// goroutines to drain their channels; the condition is driven entirely by
// fake-clock movements.
func waitFor(t *testing.T, deadline time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadlineAt := time.Now().Add(deadline)
	for time.Now().Before(deadlineAt) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	if !cond() {
		t.Fatal(msg)
	}
}

// TestScheduler_ClockJumpForward_MissedRunReschedulesWithoutCatchUpStorm
// reproduces the "schedule -> wait -> run -> reschedule" path across a
// forward wall-clock jump (ntp sync / sleep-wake). The job runs for the
// tick that fired after the jump, rolls forward past every missed tick to
// the next run in the future, and never burst-fires the missed history.
func TestScheduler_ClockJumpForward_MissedRunReschedulesWithoutCatchUpStorm(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	start := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	const interval = time.Minute
	clock := newFakeMutableClock(start)
	s := newTestScheduler(t, WithClock(clock), WithLocation(time.UTC))

	var runs atomic.Uint32
	_, err := s.NewJob(
		DurationJob(interval),
		NewTask(func() { runs.Add(1) }),
	)
	require.NoError(t, err)

	s.Start()

	// Let the first tick (T+interval) run and reschedule.
	clock.advance(interval)
	waitFor(t, 2*time.Second, func() bool { return runs.Load() == 1 },
		"first scheduled run did not fire")

	// Jump forward by ten intervals while the job waits on its next timer.
	// The one pending timer becomes due and fires exactly once; the
	// scheduler must then skip the missed ticks and arm the next timer at
	// the first future interval rather than replay nine catch-up runs.
	clock.shift(10 * interval)
	waitFor(t, 2*time.Second, func() bool { return runs.Load() == 2 },
		"the single post-jump tick did not fire")

	// No catch-up storm: the only runs are the original tick plus the one
	// pending timer that the jump made due. Any replay of missed history
	// would have raised the count well above two by the time the scheduler
	// drained the jump-triggered channel sends.
	require.Equal(t, uint32(2), runs.Load(),
		"missed ticks after a forward clock jump must be skipped, not replayed")

	// Reschedule re-anchored the cadence on the jumped clock, so the next
	// run is strictly in the future rather than an anchor pinned to now that
	// would recur on every cycle.
	waitFor(t, 2*time.Second, func() bool {
		jobs := s.Jobs()
		if len(jobs) != 1 {
			return false
		}
		nr, err := jobs[0].NextRun()
		return err == nil && nr.After(clock.Now())
	}, "next run did not settle strictly in the future after the jump")

	jobs := s.Jobs()
	require.Len(t, jobs, 1)
	nextRun, err := jobs[0].NextRun()
	require.NoError(t, err)
	require.True(t, nextRun.After(clock.Now()),
		"next run %v must be after now %v after the jump", nextRun, clock.Now())

	// Advancing one interval fires exactly one more run and the cadence keeps
	// advancing one interval at a time — no tight loop, no missed-tick replay.
	clock.advance(interval)
	waitFor(t, 2*time.Second, func() bool { return runs.Load() == 3 },
		"the rescheduled anchor after the jump did not run once")

	require.NoError(t, s.Shutdown())
}

// TestScheduler_ClockJumpBackward_DoesNotTightLoop asserts that moving the
// wall clock backwards after a run neither re-arms an already-due timer nor
// produces an immediate extra run. The pending timer is deferred and only
// fires once the clock is moved forward past it again.
func TestScheduler_ClockJumpBackward_DoesNotTightLoop(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	start := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	const interval = time.Minute
	clock := newFakeMutableClock(start)
	s := newTestScheduler(t, WithClock(clock), WithLocation(time.UTC))

	var runs atomic.Uint32
	_, err := s.NewJob(
		DurationJob(interval),
		NewTask(func() { runs.Add(1) }),
	)
	require.NoError(t, err)

	s.Start()
	clock.advance(interval)
	waitFor(t, 2*time.Second, func() bool { return runs.Load() == 1 },
		"first scheduled run did not fire")

	// Wind perceived time backwards by five intervals. Because the
	// reschedule event used one consistent now snapshot, the re-armed timer
	// is simply pushed out; no extra run may fire from the jump itself.
	clock.shift(-5 * interval)
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, uint32(1), runs.Load(),
		"a backward clock jump must not trigger an immediate extra run")

	jobs := s.Jobs()
	require.Len(t, jobs, 1)
	nextRun, err := jobs[0].NextRun()
	require.NoError(t, err)
	require.True(t, nextRun.After(clock.Now()),
		"next run %v must remain after now %v after a backward jump", nextRun, clock.Now())

	// Moving the clock forward past the pending timer fires it exactly once.
	clock.shift(10 * interval)
	waitFor(t, 2*time.Second, func() bool { return runs.Load() == 2 },
		"the next legitimately-armed run did not fire")

	require.NoError(t, s.Shutdown())
}

// TestArmJobTimer_ClampsNonPositiveDelay is a focused unit test for the
// boundary guard: even if next is at or before the now snapshot (a clock
// jump racing the arm), the timer is created with a zero delay rather than
// a negative duration, which timer implementations do not accept uniformly.
func TestArmJobTimer_ClampsNonPositiveDelay(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	now := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	fc := clockwork.NewFakeClockAt(now)
	s, err := NewScheduler(WithClock(fc))
	require.NoError(t, err)
	sch := s.(*scheduler)

	fired := make(chan struct{}, 2)
	// next == now (zero delay) and next before now (negative delay).
	for _, next := range []time.Time{now, now.Add(-time.Second)} {
		timer := sch.armJobTimer(next, now, func() {
			fired <- struct{}{}
		})
		require.NotNil(t, timer)
		fc.Advance(time.Nanosecond)
		select {
		case <-fired:
		case <-time.After(2 * time.Second):
			t.Fatal("zero/negative-delay timer did not fire on the next turn")
		}
		timer.Stop()
	}
	require.NoError(t, sch.Shutdown())
}

// TestScheduler_LimitedRuns_RemovalLeavesNoDetachedGoroutine verifies that
// reaching the WithLimitedRuns limit converges to the single removeJob
// entry on the scheduler goroutine. Previously this path bounced over
// removeJobCh through a detached goroutine; the job must still be removed
// promptly and no divergent terminal state is observable.
func TestScheduler_LimitedRuns_RemovalLeavesNoDetachedGoroutine(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	s := newTestScheduler(t)

	_, err := s.NewJob(
		DurationJob(time.Hour),
		NewTask(func() {}),
		WithStartAt(WithStartImmediately()),
		WithLimitedRuns(1),
	)
	require.NoError(t, err)

	s.Start()
	waitFor(t, 2*time.Second, func() bool { return len(s.Jobs()) == 0 },
		"a job that reached its run limit was not removed")

	require.NoError(t, s.Shutdown())
}

// TestScheduler_RemoveJob_IsIdempotent drives duplicate removals (a retry
// after cancellation) through the same terminal entry and asserts the job
// converges to a single gone state with no panic or state resurrection.
func TestScheduler_RemoveJob_IsIdempotent(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	s := newTestScheduler(t)
	j, err := s.NewJob(
		DurationJob(time.Hour),
		NewTask(func() {}),
	)
	require.NoError(t, err)

	require.NoError(t, s.RemoveJob(j.ID()))
	// A second removal reports not-found rather than panicking; internal
	// duplicate remove requests simply no-op inside removeJob.
	assert.ErrorIs(t, s.RemoveJob(j.ID()), ErrJobNotFound)
	require.Empty(t, s.Jobs())

	require.NoError(t, s.Shutdown())
}

// TestScheduler_Stop_ClosesIntakeBeforeDraining asserts the shutdown
// ordering contract: after StopJobs returns, the job timer is stopped and
// its context cancelled (the intake is closed) before a subsequent Start
// re-arms a fresh timer. A timer that was pending at stop time must not
// sneak a run in while stopped or after the restart.
func TestScheduler_Stop_ClosesIntakeBeforeDraining(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	start := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	const interval = time.Minute
	clock := newFakeMutableClock(start)
	s := newTestScheduler(t, WithClock(clock), WithLocation(time.UTC))

	var runs atomic.Uint32
	_, err := s.NewJob(
		DurationJob(interval),
		NewTask(func() { runs.Add(1) }),
	)
	require.NoError(t, err)

	s.Start()
	clock.advance(interval)
	waitFor(t, 2*time.Second, func() bool { return runs.Load() == 1 },
		"first scheduled run did not fire")

	require.NoError(t, s.StopJobs())

	// Move fake time well past the would-be tick while stopped. The old timer
	// was stopped during shutdown, so this must produce no run.
	clock.advance(10 * interval)
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, uint32(1), runs.Load(),
		"a timer pending at stop must not fire while stopped")

	// Restart arms a fresh timer via prepareFirstRun and the job resumes.
	s.Start()
	clock.advance(interval)
	waitFor(t, 2*time.Second, func() bool { return runs.Load() == 2 },
		"job did not resume after Start following StopJobs")

	require.NoError(t, s.Shutdown())
}
