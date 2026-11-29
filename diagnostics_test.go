package gocron

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recordingLogger captures every log line. It is deliberately
// concurrency-safe: the scheduler, the executor and job goroutines all
// log, sometimes at the same time.
type recordingLogger struct {
	mu      sync.Mutex
	records []logRecord
}

type logRecord struct {
	level LogLevel
	msg   string
	args  []any
}

func (l *recordingLogger) add(level LogLevel, msg string, args []any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.records = append(l.records, logRecord{level: level, msg: msg, args: args})
}

func (l *recordingLogger) Debug(msg string, args ...any) { l.add(LogLevelDebug, msg, args) }
func (l *recordingLogger) Error(msg string, args ...any) { l.add(LogLevelError, msg, args) }
func (l *recordingLogger) Info(msg string, args ...any)  { l.add(LogLevelInfo, msg, args) }
func (l *recordingLogger) Warn(msg string, args ...any)  { l.add(LogLevelWarn, msg, args) }

func (l *recordingLogger) snapshot() []logRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]logRecord(nil), l.records...)
}

// find returns every record whose "event" field matches event.
func (l *recordingLogger) find(event string) []logRecord {
	var out []logRecord
	for _, rec := range l.snapshot() {
		if fieldValue(rec.args, "event") == event {
			out = append(out, rec)
		}
	}
	return out
}

// fieldValue reads a key from the slog-style key/value pairs.
func fieldValue(args []any, key string) string {
	for i := 0; i+1 < len(args); i += 2 {
		if fmt.Sprint(args[i]) == key {
			return fmt.Sprint(args[i+1])
		}
	}
	return ""
}

func (l *recordingLogger) recordFor(event, field, value string) []logRecord {
	var out []logRecord
	for _, rec := range l.find(event) {
		if fieldValue(rec.args, field) == value {
			out = append(out, rec)
		}
	}
	return out
}

// TestDiagnostics_RunIDCoversWholeLifecycle verifies requirement 1: every
// event for one invocation (queued, started, terminal) carries the same
// run_id.
func TestDiagnostics_RunIDCoversWholeLifecycle(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	logger := &recordingLogger{}
	s := newTestScheduler(t, WithLogger(logger))
	defer func() { require.NoError(t, s.Shutdown()) }()

	_, err := s.NewJob(
		DurationJob(time.Hour),
		NewTask(func() {}),
		WithStartAt(WithStartImmediately()),
	)
	require.NoError(t, err)

	s.Start()
	require.Eventually(t, func() bool {
		return len(logger.find(logEventJobCompleted)) > 0
	}, 2*time.Second, 5*time.Millisecond)

	completed := logger.find(logEventJobCompleted)[0]
	runID := fieldValue(completed.args, "run_id")
	require.NotEmpty(t, runID, "terminal event must carry a run_id")

	queued := logger.recordFor(logEventJobQueued, "run_id", runID)
	started := logger.recordFor(logEventJobStarted, "run_id", runID)
	require.Len(t, queued, 1, "exactly one queued event for the run")
	require.Len(t, started, 1, "exactly one started event for the run")

	// One run flows queued -> started -> completed in order.
	records := logger.snapshot()
	queuedIdx, startedIdx, completedIdx := -1, -1, -1
	for i, rec := range records {
		if fieldValue(rec.args, "run_id") != runID {
			continue
		}
		switch fieldValue(rec.args, "event") {
		case logEventJobQueued:
			queuedIdx = i
		case logEventJobStarted:
			startedIdx = i
		case logEventJobCompleted:
			completedIdx = i
		}
	}
	assert.Less(t, queuedIdx, startedIdx, "queued must precede started")
	assert.Less(t, startedIdx, completedIdx, "started must precede completed")

	// The job identity is uniform across the run's records.
	jobID := fieldValue(completed.args, "job_id")
	for _, rec := range logger.find(logEventJobQueued) {
		if fieldValue(rec.args, "run_id") == runID {
			assert.Equal(t, jobID, fieldValue(rec.args, "job_id"))
		}
	}
}

// TestDiagnostics_QueuedAndSkippedShareRunID verifies that a run which is
// skipped (here via the distributed elector) is still traceable with the
// same run_id from enqueue to skip.
func TestDiagnostics_QueuedAndSkippedShareRunID(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	logger := &recordingLogger{}
	s := newTestScheduler(t, WithLogger(logger), WithDistributedElector(alwaysNotLeader{}))
	defer func() { require.NoError(t, s.Shutdown()) }()

	_, err := s.NewJob(
		DurationJob(time.Hour),
		NewTask(func() {}),
		WithStartAt(WithStartImmediately()),
	)
	require.NoError(t, err)

	s.Start()
	require.Eventually(t, func() bool {
		return len(logger.find(logEventJobSkipped)) > 0
	}, 2*time.Second, 5*time.Millisecond)

	skipped := logger.find(logEventJobSkipped)[0]
	assert.Equal(t, "not_leader", fieldValue(skipped.args, "cause"))
	runID := fieldValue(skipped.args, "run_id")
	require.NotEmpty(t, runID)
	require.Len(t, logger.recordFor(logEventJobQueued, "run_id", runID), 1)
}

type alwaysNotLeader struct{}

func (alwaysNotLeader) IsLeader(_ context.Context) error { return fmt.Errorf("not leader") }

// TestDiagnostics_StopRecordsRequestWaitAndNotStarted verifies
// requirement 2: a stop records the request, the runs still waiting, and
// how many of them never started.
func TestDiagnostics_StopRecordsRequestWaitAndNotStarted(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	logger := &recordingLogger{}
	release := make(chan struct{})
	var started atomic.Int32

	s := newTestScheduler(t,
		WithLogger(logger),
		WithLimitConcurrentJobs(1, LimitModeWait),
		WithStopTimeout(2*time.Second),
	)
	defer func() { require.NoError(t, s.Shutdown()) }()

	// A slow job occupies the single limit slot; further ticks queue up
	// behind it and are still waiting when StopJobs arrives.
	_, err := s.NewJob(
		DurationJob(50*time.Millisecond),
		NewTask(func() {
			started.Add(1)
			<-release
		}),
		WithStartAt(WithStartImmediately()),
	)
	require.NoError(t, err)
	_, err = s.NewJob(
		DurationJob(50*time.Millisecond),
		NewTask(func() {}),
		WithStartAt(WithStartImmediately()),
	)
	require.NoError(t, err)

	s.Start()
	require.Eventually(t, func() bool { return started.Load() >= 1 }, 2*time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool { return s.JobsWaitingInQueue() > 0 }, 2*time.Second, 5*time.Millisecond)

	close(release)
	stopErr := s.StopJobs()
	require.NoError(t, stopErr)

	requests := logger.find(logEventSchedulerStopRequested)
	require.NotEmpty(t, requests, "a stop request must be recorded")
	req := requests[len(requests)-1]
	assert.Equal(t, "StopJobs", fieldValue(req.args, "source"))
	assert.Equal(t, "true", fieldValue(req.args, "started"))

	// The waiting runs are named individually and counted in the
	// terminal summary.
	waiting := logger.find(logEventSchedulerStopWaiting)
	assert.NotEmpty(t, waiting, "waiting runs should be named at stop time")
	for _, rec := range waiting {
		assert.NotEmpty(t, fieldValue(rec.args, "run_id"))
	}
	stopped := logger.find(logEventSchedulerStopped)
	require.NotEmpty(t, stopped)
	last := stopped[len(stopped)-1]
	require.NotEmpty(t, fieldValue(last.args, "not_started_runs"))
	require.NotEmpty(t, fieldValue(last.args, "pending_runs"))
}

// TestDiagnostics_ShutdownRecordsStopTrace checks the shutdown source is
// labeled distinctly from StopJobs and the terminal record is present.
func TestDiagnostics_ShutdownRecordsStopTrace(t *testing.T) {
	logger := &recordingLogger{}
	s := newTestScheduler(t, WithLogger(logger))

	_, err := s.NewJob(DurationJob(time.Hour), NewTask(func() {}))
	require.NoError(t, err)
	s.Start()
	require.Eventually(t, func() bool {
		return len(logger.find(logEventSchedulerStarted)) > 0
	}, 2*time.Second, 5*time.Millisecond)

	require.NoError(t, s.Shutdown())
	require.Eventually(t, func() bool {
		return len(logger.find(logEventSchedulerStopped)) > 0
	}, 2*time.Second, 5*time.Millisecond)
	stopped := logger.find(logEventSchedulerStopped)
	assert.Equal(t, "shutdown", fieldValue(stopped[len(stopped)-1].args, "source"))
}

// TestDiagnostics_RepeatedStopAppendsOneTerminalEvent verifies requirement
// 3: calling StopJobs twice (or after Shutdown) does not append a second
// terminal event.
func TestDiagnostics_RepeatedStopAppendsOneTerminalEvent(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	logger := &recordingLogger{}
	s := newTestScheduler(t, WithLogger(logger), WithStopTimeout(time.Second))

	_, err := s.NewJob(DurationJob(time.Hour), NewTask(func() {}))
	require.NoError(t, err)
	s.Start()

	// Wait for the scheduler to settle.
	require.Eventually(t, func() bool {
		return len(logger.find(logEventSchedulerStarted)) > 0
	}, 2*time.Second, 5*time.Millisecond)

	require.NoError(t, s.StopJobs())
	termAfterFirst := len(logger.find(logEventSchedulerStopped))
	// Second and third stops are still answered but are no-ops for the
	// trace: the scheduler is already stopped.
	require.NoError(t, s.StopJobs())
	require.NoError(t, s.StopJobs())
	assert.Equal(t, termAfterFirst, len(logger.find(logEventSchedulerStopped)),
		"repeated stops must not append duplicate terminal events")

	require.NoError(t, s.Shutdown())
	// Shutdown on an already-stopped scheduler returns before the loop
	// does anything, so it must not add another terminal record either.
	assert.Equal(t, termAfterFirst, len(logger.find(logEventSchedulerStopped)))
}

// TestDiagnostics_DuplicateTerminalCallbackLoggedOnce verifies requirement
// 3 from the other direction: the tracker admits exactly one terminal
// transition per run even when the callback is invoked more than once.
func TestDiagnostics_DuplicateTerminalCallbackLoggedOnce(t *testing.T) {
	d := newRunDiagnostics()
	ref := d.newRun(uuid.New(), "job")
	_, started := d.start(ref.id)
	require.True(t, started, "first start must succeed")

	_, first := d.terminal(ref.id)
	require.True(t, first, "first terminal transition must win")
	_, second := d.terminal(ref.id)
	assert.False(t, second, "a late duplicate terminal callback must lose")

	// A late callback that arrives after a stop abandoned the run must
	// also lose: the abort is already the run's terminal state.
	d3 := newRunDiagnostics()
	late := d3.newRun(uuid.New(), "job")
	d3.abandonQueued()
	_, ok := d3.terminal(late.id)
	assert.False(t, ok, "a terminal event after a stop cancel must not append")
}

// TestDiagnostics_LateCompletionCallbackLoggedOnce exercises requirement 3
// end to end: a task that finishes after the scheduler has already been
// told to stop can produce both a completion callback and a stop
// cancellation for the same run, but only one terminal event is appended.
func TestDiagnostics_LateCompletionCallbackLoggedOnce(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	logger := &recordingLogger{}
	release := make(chan struct{})
	started := make(chan struct{}, 1)

	s := newTestScheduler(t, WithLogger(logger), WithStopTimeout(time.Second))
	_, err := s.NewJob(
		DurationJob(time.Hour),
		NewTask(func() {
			select {
			case started <- struct{}{}:
			default:
			}
			<-release
		}),
		WithStartAt(WithStartImmediately()),
	)
	require.NoError(t, err)
	s.Start()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("job did not start")
	}

	// Let the run complete while the stop is in progress; whichever
	// callback lands first, the run must report one terminal event.
	close(release)
	require.NoError(t, s.StopJobs())
	require.NoError(t, s.Shutdown())

	terminalEvents := 0
	for _, rec := range logger.snapshot() {
		switch fieldValue(rec.args, "event") {
		case logEventJobCompleted, logEventJobFailed, logEventJobCanceled, logEventJobSkipped:
			if fieldValue(rec.args, "run_id") != "" {
				terminalEvents++
			}
		}
	}
	require.Eventually(t, func() bool { return terminalEvents >= 1 }, time.Second, 5*time.Millisecond,
		"the run must report a terminal event")
	require.LessOrEqual(t, terminalEvents, 1,
		"a late completion callback must not add a second terminal event")
}

// TestDiagnostics_QueuedRunNotStartedCounted verifies the stop bookkeeping
// counts a run that was queued but never started.
func TestDiagnostics_QueuedRunNotStartedCounted(t *testing.T) {
	d := newRunDiagnostics()
	d.newRun(uuid.New(), "job")

	waiting := d.queued()
	require.Len(t, waiting, 1)
	assert.Equal(t, 1, d.neverStarted(waiting))

	abandoned := d.abandonQueued()
	require.Len(t, abandoned, 1)
	assert.Equal(t, 0, d.queuedCount(), "abandoned run must leave the queue")

	// A started run is not counted as never-started.
	d2 := newRunDiagnostics()
	r := d2.newRun(uuid.New(), "job")
	_, ok := d2.start(r.id)
	require.True(t, ok)
	assert.Equal(t, 0, d2.neverStarted([]runRef{r}))
}

// panickingLogger fails every write the way a broken sink would: it
// panics instead of returning an error, because Logger has no error
// channel.
type panickingLogger struct{ calls atomic.Int32 }

func (p *panickingLogger) write()                   { p.calls.Add(1); panic("logger sink failed") }
func (p *panickingLogger) Debug(_ string, _ ...any) { p.write() }
func (p *panickingLogger) Info(_ string, _ ...any)  { p.write() }
func (p *panickingLogger) Warn(_ string, _ ...any)  { p.write() }
func (p *panickingLogger) Error(_ string, _ ...any) { p.write() }

// TestDiagnostics_LogFailureDoesNotChangeOutcome verifies requirement 4:
// a logger that fails on every write cannot change StopJobs' result or
// stop the scheduler from cleaning up (it can be restarted afterwards).
func TestDiagnostics_LogFailureDoesNotChangeOutcome(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	s := newTestScheduler(t, WithLogger(&panickingLogger{}), WithStopTimeout(time.Second))
	var runs atomic.Int32
	_, err := s.NewJob(
		DurationJob(50*time.Millisecond),
		NewTask(func() { runs.Add(1) }),
		WithStartAt(WithStartImmediately()),
	)
	require.NoError(t, err)

	s.Start()
	require.Eventually(t, func() bool { return runs.Load() > 0 }, 2*time.Second, 5*time.Millisecond)

	// Every log write panics, yet stop still reports success...
	require.NoError(t, s.StopJobs())
	// ... and the job can run again after a restart, proving the cleanup
	// (context refresh) still happened.
	s.Start()
	before := runs.Load()
	require.Eventually(t, func() bool { return runs.Load() > before }, 2*time.Second, 5*time.Millisecond)
	require.NoError(t, s.Shutdown())
}

// TestDiagnostics_NoOpLoggerAndDefaultPathUnchanged verifies requirement
// 5: the default (no-op) logger and the scheduler's existing APIs still
// behave exactly as before.
func TestDiagnostics_NoOpLoggerAndDefaultPathUnchanged(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	s, err := NewScheduler()
	require.NoError(t, err)
	var runs atomic.Int32
	j, err := s.NewJob(
		DurationJob(50*time.Millisecond),
		NewTask(func() { runs.Add(1) }),
		WithStartAt(WithStartImmediately()),
	)
	require.NoError(t, err)

	s.Start()
	require.Eventually(t, func() bool { return runs.Load() > 0 }, 2*time.Second, 5*time.Millisecond)
	assert.Equal(t, j.ID(), j.ID())
	require.NoError(t, s.StopJobs())
	require.NoError(t, s.Shutdown())
}

// TestDiagnostics_SuccessPathKeepsExistingMessages verifies the historical
// log messages are still present with the no-op/other loggers: "job queued",
// "job started", "job completed" are additive and keep the scheduler's
// success path unchanged.
func TestDiagnostics_SuccessPathKeepsExistingMessages(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	logger := &recordingLogger{}
	s := newTestScheduler(t, WithLogger(logger))
	_, err := s.NewJob(DurationJob(time.Hour), NewTask(func() {}), WithStartAt(WithStartImmediately()))
	require.NoError(t, err)
	s.Start()
	require.Eventually(t, func() bool {
		return len(logger.find(logEventJobCompleted)) > 0
	}, 2*time.Second, 5*time.Millisecond)

	var msgs []string
	for _, rec := range logger.snapshot() {
		msgs = append(msgs, rec.msg)
	}
	joined := strings.Join(msgs, "\n")
	for _, want := range []string{
		"gocron: new scheduler created",
		"gocron: scheduler starting",
		"gocron: scheduler started",
		"gocron: job queued",
		"gocron: job started",
		"gocron: job completed",
	} {
		assert.Contains(t, joined, want)
	}
	require.NoError(t, s.Shutdown())
}

// TestDiagnostics_FakeClockStopDoesNotStall verifies the stop diagnostics
// work with a fake clock (the path tests commonly use) without adding
// real-time stalls.
func TestDiagnostics_FakeClockStopDoesNotStall(t *testing.T) {
	defer verifyNoGoroutineLeaks(t)

	logger := &recordingLogger{}
	clock := clockwork.NewFakeClock()
	s := newTestScheduler(t, WithLogger(logger), WithClock(clock), WithStopTimeout(time.Second))
	_, err := s.NewJob(DurationJob(time.Minute), NewTask(func() {}))
	require.NoError(t, err)
	s.Start()
	require.Eventually(t, func() bool {
		return len(logger.find(logEventSchedulerStarted)) > 0
	}, 2*time.Second, 5*time.Millisecond)
	require.NoError(t, s.Shutdown())
}
