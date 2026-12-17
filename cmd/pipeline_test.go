package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tmccann21/mongopuff/internal/config"
	"github.com/tmccann21/mongopuff/internal/health"
	"github.com/tmccann21/mongopuff/internal/mongo"
	"github.com/tmccann21/mongopuff/internal/transform"
	"github.com/tmccann21/mongopuff/internal/writer"
)

// These tests run one collection's whole CDC pipeline through runCDCDirect or
// runCDCSpooled, with only MongoDB and turbopuffer faked. They cover what the
// consumeStream tests cannot: the flush closures, the shutdown wiring, the
// flush timer, and the spooled errgroup. Every test runs under synctest, so
// synctest.Wait replaces sleeps and timers run on the bubble's clock.

// blockingStream ends the way a live change stream does: once its events run
// out, Next blocks until ctx is cancelled, and Err then reports the
// cancellation.
type blockingStream struct {
	*fakeStream
	pauses map[int]time.Duration // index of an event → wait before delivering it
	err    error
}

func (s *blockingStream) Next(ctx context.Context) bool {
	if d, ok := s.pauses[s.pos]; ok {
		select {
		case <-time.After(d):
		case <-ctx.Done():
			s.err = ctx.Err()
			return false
		}
	}
	if s.fakeStream.Next(ctx) {
		return true
	}
	<-ctx.Done()
	s.err = ctx.Err()
	return false
}

func (s *blockingStream) Err() error { return s.err }

// fakeStore serves one change stream and records each resume token saved.
// Before recording a token it checks the invariant of task 18: every event up
// to the token is in turbopuffer, in the DLQ or, in spooled mode, in a spool
// segment on disk.
type fakeStore struct {
	pipelineStore // backfill methods are not faked; calling one panics

	t        *testing.T
	stream   *blockingStream
	tpuf     *fakeTpuf
	dlq      *recordingDLQ
	spoolDir string // the collection's spool directory; empty in direct mode

	mu     sync.Mutex
	tokens []string
}

func (s *fakeStore) LoadCollectionState(context.Context, string) (mongo.CollectionState, error) {
	return mongo.CollectionState{}, nil
}

func (s *fakeStore) OpenChangeStream(context.Context, string, []byte, bool) (changeStream, error) {
	return s.stream, nil
}

func (s *fakeStore) SaveResumeToken(ctx context.Context, _ string, resumeToken []byte) error {
	// Like a real write, fail on a cancelled context.
	if err := ctx.Err(); err != nil {
		return err
	}
	s.checkCovered(string(resumeToken))
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tokens = append(s.tokens, string(resumeToken))
	return nil
}

func (s *fakeStore) savedTokens() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.tokens)
}

// checkCovered reports every event up to token whose document is not yet
// written, DLQ'd or spooled. Every event in these tests is an insert, so each
// one becomes exactly one document or one DLQ entry.
func (s *fakeStore) checkCovered(token string) {
	i := slices.IndexFunc(s.stream.events, func(e streamEvent) bool { return e.token == token })
	if i < 0 {
		s.t.Errorf("saved resume token %q, which no event carries", token)
		return
	}
	covered := s.covered()
	for _, e := range s.stream.events[:i+1] {
		id, err := transform.SerializeID(e.event.DocumentID)
		if err != nil {
			s.t.Errorf("event %q: %v", e.token, err)
			continue
		}
		if !covered[id] {
			s.t.Errorf("saved resume token %q before document %q was written, DLQ'd or spooled", token, id)
		}
	}
}

// covered returns the IDs of every document now spooled, written or DLQ'd.
// The spool is read first: delivery writes a segment to turbopuffer before it
// removes it, so a document cannot leave the spool unseen between the reads.
func (s *fakeStore) covered() map[string]bool {
	ids := map[string]bool{}
	if s.spoolDir != "" {
		segments, err := filepath.Glob(filepath.Join(s.spoolDir, "*.spool"))
		if err != nil {
			s.t.Errorf("listing spool segments: %v", err)
		}
		for _, seg := range segments {
			data, err := os.ReadFile(seg)
			if errors.Is(err, fs.ErrNotExist) {
				continue // delivered since the listing
			}
			if err != nil {
				s.t.Errorf("reading spool segment: %v", err)
				continue
			}
			var actions []transform.Action
			if err := json.Unmarshal(data, &actions); err != nil {
				s.t.Errorf("decoding spool segment %s: %v", seg, err)
				continue
			}
			for _, a := range actions {
				ids[a.DocumentID] = true
			}
		}
	}
	for _, call := range s.tpuf.getCalls() {
		for _, a := range call.actions {
			ids[a.DocumentID] = true
		}
	}
	for _, e := range s.dlq.getEntries() {
		ids[e.DocumentID] = true
	}
	return ids
}

// pipelineRun is a CDC pipeline running in its own goroutine.
type pipelineRun struct {
	store  *fakeStore
	cancel context.CancelFunc // SIGTERM
	done   chan struct{}      // closed when the pipeline returns
	err    error              // the pipeline's error; read only after done is closed
}

// startPipeline runs the CDC pipeline for backfillCollConfig over stream,
// spooled or direct, until stop is called. Call it inside a synctest bubble.
func startPipeline(t *testing.T, spooled bool, global config.GlobalConfig, stream *blockingStream, tp *fakeTpuf, dlq *recordingDLQ) *pipelineRun {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	store := &fakeStore{t: t, stream: stream, tpuf: tp, dlq: dlq}
	p := &collectionPipeline{
		coll:   backfillCollConfig(),
		writer: writer.New(tp, dlq),
		dlq:    dlq,
		store:  store,
	}
	r := &pipelineRun{store: store, cancel: cancel, done: make(chan struct{})}

	run := func() error { return p.runCDCDirect(ctx, global, health.NewStatus()) }
	if spooled {
		global.SpoolDir = t.TempDir()
		store.spoolDir = filepath.Join(global.SpoolDir, p.coll.Name)
		run = func() error { return p.runCDCSpooled(ctx, global) }
	}
	go func() {
		defer close(r.done)
		r.err = run()
	}()
	// synctest.Test waits for every goroutine in the bubble, so a test that
	// fails before stopping the pipeline must still stop it.
	t.Cleanup(func() {
		cancel()
		<-r.done
	})
	return r
}

// stop sends SIGTERM and returns the pipeline's error once it has returned.
func (r *pipelineRun) stop() error {
	r.cancel()
	<-r.done
	return r.err
}

// exited reports whether the pipeline has returned on its own.
func (r *pipelineRun) exited() bool {
	select {
	case <-r.done:
		return true
	default:
		return false
	}
}

// inserts returns an insert of each id into tenant "a", with resume token
// "tok-<id>".
func inserts(t *testing.T, ids ...string) []streamEvent {
	t.Helper()
	events := make([]streamEvent, 0, len(ids))
	for _, id := range ids {
		events = append(events, streamEvent{event: insertEvent(t, tenantDoc(id, "a")), token: "tok-" + id})
	}
	return events
}

func TestPipeline_CountFlush(t *testing.T) {
	// A loop that ignores the count threshold leaves every event to the timer,
	// and a reader that takes an event's resume token after its next Next
	// saves a token past events not yet written.
	synctest.Test(t, func(t *testing.T) {
		stream := &blockingStream{fakeStream: &fakeStream{events: inserts(t, "a", "b", "c", "d", "e")}}
		global := config.GlobalConfig{BatchFlushCount: 2, BatchFlushTimeMs: 60000}
		r := startPipeline(t, false, global, stream, &fakeTpuf{}, &recordingDLQ{})

		synctest.Wait()
		if got, want := r.store.savedTokens(), []string{"tok-b", "tok-d"}; !slices.Equal(got, want) {
			t.Errorf("saved resume tokens %q, want %q", got, want)
		}
		r.stop()
	})
}

func TestPipeline_TimerFlushWhileIdle(t *testing.T) {
	// A batch below the count threshold is written once the flush interval
	// passes, even though no further event arrives to trigger a flush.
	synctest.Test(t, func(t *testing.T) {
		stream := &blockingStream{fakeStream: &fakeStream{events: inserts(t, "a")}}
		global := config.GlobalConfig{BatchFlushCount: 100, BatchFlushTimeMs: 1000}
		r := startPipeline(t, false, global, stream, &fakeTpuf{}, &recordingDLQ{})

		time.Sleep(2 * time.Second)
		synctest.Wait()
		if got, want := r.store.savedTokens(), []string{"tok-a"}; !slices.Equal(got, want) {
			t.Errorf("saved resume tokens %q, want %q", got, want)
		}
		r.stop()
	})
}

func TestPipeline_SIGTERMFlushesPendingBatch(t *testing.T) {
	// SIGTERM cancels the run context with a batch still pending. Its final
	// flush must run on a context of its own, or it fails and the batch's
	// token is never saved. In spooled mode the batch goes to the spool after
	// delivery has stopped, so the errgroup's context is cancelled too.
	for _, spooled := range []bool{false, true} {
		name := "direct"
		if spooled {
			name = "spooled"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				stream := &blockingStream{fakeStream: &fakeStream{events: inserts(t, "a", "b")}}
				global := config.GlobalConfig{BatchFlushCount: 100, BatchFlushTimeMs: 60000}
				r := startPipeline(t, spooled, global, stream, &fakeTpuf{}, &recordingDLQ{})

				synctest.Wait()
				if tokens := r.store.savedTokens(); len(tokens) != 0 {
					t.Fatalf("saved resume tokens %q before SIGTERM, so the batch was not pending", tokens)
				}
				r.stop()
				if got, want := r.store.savedTokens(), []string{"tok-b"}; !slices.Equal(got, want) {
					t.Errorf("saved resume tokens %q, want %q", got, want)
				}
			})
		})
	}
}

func TestPipeline_FailedFlushStopsCollection(t *testing.T) {
	// A batch that can be neither written nor DLQ'd must stop the collection.
	// If the pipeline carries on, the next successful flush saves a later
	// token and a restart never replays the failed batch. A timer flush has no
	// caller to return its error to (task 19).
	tests := []struct {
		name   string
		global config.GlobalConfig
		pauses map[int]time.Duration
	}{
		{
			// a is flushed alone, then b's flush fails.
			name:   "count",
			global: config.GlobalConfig{BatchFlushCount: 1, BatchFlushTimeMs: 60000},
		},
		{
			// The timer flushes a and b together, and that flush fails. c
			// arrives after it.
			name:   "timer",
			global: config.GlobalConfig{BatchFlushCount: 100, BatchFlushTimeMs: 1000},
			pauses: map[int]time.Duration{2: 2 * time.Second},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				writeErr := errors.New("write failed")
				tp := &fakeTpuf{hook: func(_ context.Context, actions []transform.Action) error {
					if slices.ContainsFunc(actions, func(a transform.Action) bool { return a.DocumentID == "b" }) {
						return writeErr
					}
					return nil
				}}
				dlq := &recordingDLQ{err: errors.New("dlq unavailable")}
				stream := &blockingStream{fakeStream: &fakeStream{events: inserts(t, "a", "b", "c")}, pauses: tt.pauses}
				r := startPipeline(t, false, tt.global, stream, tp, dlq)

				// Long enough for a pipeline that carried on to flush c.
				time.Sleep(5 * time.Second)
				synctest.Wait()
				if !r.exited() {
					t.Fatal("pipeline still running after a flush that could be neither written nor DLQ'd")
				}
				if r.err == nil {
					t.Error("pipeline returned nil after a failed flush")
				}
				if tokens := r.store.savedTokens(); slices.Contains(tokens, "tok-c") {
					t.Errorf("saved resume tokens %q, past the failed batch", tokens)
				}
			})
		})
	}
}

func TestPipeline_WriteHeldAtSIGTERM(t *testing.T) {
	// A write that never returns must not hold up shutdown past
	// ShutdownTimeout. The process would be killed mid-write instead of
	// exiting cleanly. The batch's token is not saved, so a restart replays it.
	synctest.Test(t, func(t *testing.T) {
		tp := &fakeTpuf{hook: func(ctx context.Context, _ []transform.Action) error {
			<-ctx.Done()
			return ctx.Err()
		}}
		stream := &blockingStream{fakeStream: &fakeStream{events: inserts(t, "a")}}
		global := config.GlobalConfig{BatchFlushCount: 1, BatchFlushTimeMs: 60000, ShutdownTimeoutMs: 2000}
		r := startPipeline(t, false, global, stream, tp, &recordingDLQ{})

		synctest.Wait() // a's write is held
		start := time.Now()
		r.stop()
		if took := time.Since(start); took > global.ShutdownTimeout() {
			t.Errorf("pipeline took %s to stop after SIGTERM with a write held, want at most %s", took, global.ShutdownTimeout())
		}
		if tokens := r.store.savedTokens(); len(tokens) != 0 {
			t.Errorf("saved resume tokens %q for a write that never finished", tokens)
		}
	})
}

func TestPipeline_FlushInFlightAtSIGTERMCompletes(t *testing.T) {
	// SIGTERM should not fail a flush that is already writing. If the write
	// finishes within ShutdownTimeout, its token is saved and a restart does
	// not replay the batch.
	t.Skip("task 37: a flush in flight at SIGTERM runs on the run context and fails")
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		tp := &fakeTpuf{hook: func(ctx context.Context, _ []transform.Action) error {
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}}
		stream := &blockingStream{fakeStream: &fakeStream{events: inserts(t, "a")}}
		global := config.GlobalConfig{BatchFlushCount: 1, BatchFlushTimeMs: 60000, ShutdownTimeoutMs: 2000}
		r := startPipeline(t, false, global, stream, tp, &recordingDLQ{})

		synctest.Wait() // a's write is held
		r.cancel()
		synctest.Wait() // the pipeline has seen SIGTERM
		close(release)
		r.stop()
		if got, want := r.store.savedTokens(), []string{"tok-a"}; !slices.Equal(got, want) {
			t.Errorf("saved resume tokens %q, want %q", got, want)
		}
	})
}

func TestPipeline_SIGTERMIsNotAnError(t *testing.T) {
	// runCDC logs a pipeline's error as "collection CDC stopped" at error
	// level, which a clean shutdown should not trigger.
	t.Skip("task 37: SIGTERM ends the stream with context.Canceled, which the pipeline returns")
	synctest.Test(t, func(t *testing.T) {
		stream := &blockingStream{fakeStream: &fakeStream{events: inserts(t, "a")}}
		global := config.GlobalConfig{BatchFlushCount: 100, BatchFlushTimeMs: 60000}
		r := startPipeline(t, false, global, stream, &fakeTpuf{}, &recordingDLQ{})

		synctest.Wait()
		if err := r.stop(); err != nil {
			t.Errorf("pipeline returned %v on SIGTERM, want nil", err)
		}
	})
}
