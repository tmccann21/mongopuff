package batch

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tmccann21/mongopuff/internal/config"
	"github.com/tmccann21/mongopuff/internal/transform"
)

type flushSpy struct {
	mu    sync.Mutex
	calls []flushCall
	err   error
}

type flushCall struct {
	actions     []transform.Action
	resumeToken []byte
}

func (s *flushSpy) fn() FlushFunc {
	return func(ctx context.Context, actions []transform.Action, resumeToken []byte) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.calls = append(s.calls, flushCall{
			actions:     actions,
			resumeToken: resumeToken,
		})
		return s.err
	}
}

func (s *flushSpy) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

func (s *flushSpy) lastCall() flushCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls[len(s.calls)-1]
}

func (s *flushSpy) call(i int) flushCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls[i]
}

// testConfig returns an Effective() config with overridden thresholds.
func testConfig(count, intervalMs int) config.GlobalConfig {
	return config.GlobalConfig{
		BatchFlushCount:  count,
		BatchFlushTimeMs: intervalMs,
	}
}

// upsertAction builds an upsert action with the given ID and attributes.
func upsertAction(id string, attrs map[string]any) transform.Action {
	return transform.Action{
		Type:       transform.ActionUpsert,
		DocumentID: id,
		Attributes: attrs,
	}
}

// deleteAction builds a delete action with the given ID.
func deleteAction(id string) transform.Action {
	return transform.Action{
		Type:       transform.ActionDelete,
		DocumentID: id,
	}
}

// smallUpsert builds a small upsert (~20-30 bytes serialized).
func smallUpsert(id string) transform.Action {
	return upsertAction(id, map[string]any{"k": "v"})
}

func TestBatchFlushOnCount(t *testing.T) {
	spy := &flushSpy{}
	cfg := testConfig(3, 60000) // high time so only count triggers
	b := New(context.Background(), cfg, spy.fn())
	defer b.Close(context.Background())

	for i := range 3 {
		if err := b.Add(context.Background(), []transform.Action{smallUpsert(fmt.Sprintf("id-%d", i))}, []byte("tok")); err != nil {
			t.Fatalf("Add(%d): %v", i, err)
		}
	}

	if spy.callCount() != 1 {
		t.Fatalf("expected 1 flush call, got %d", spy.callCount())
	}
	if got := len(spy.lastCall().actions); got != 3 {
		t.Errorf("flushed %d actions, want 3", got)
	}
}

func TestBatchFlushOnInterval(t *testing.T) {
	spy := &flushSpy{}
	cfg := testConfig(9999, 50) // 50ms interval

	b := New(context.Background(), cfg, spy.fn())
	defer b.Close(context.Background())

	if err := b.Add(context.Background(), []transform.Action{smallUpsert("a")}, []byte("tok")); err != nil {
		t.Fatal(err)
	}

	// Wait for the timer to fire.
	time.Sleep(200 * time.Millisecond)

	if spy.callCount() != 1 {
		t.Fatalf("expected 1 flush after interval, got %d", spy.callCount())
	}
	if got := len(spy.lastCall().actions); got != 1 {
		t.Errorf("flushed %d actions, want 1", got)
	}
}

func TestBatchDedupSameID(t *testing.T) {
	spy := &flushSpy{}
	cfg := testConfig(9999, 60000)
	b := New(context.Background(), cfg, spy.fn())
	defer b.Close(context.Background())

	if err := b.Add(context.Background(), []transform.Action{upsertAction("a", map[string]any{"v": 1})}, []byte("t1")); err != nil {
		t.Fatal(err)
	}
	if err := b.Add(context.Background(), []transform.Action{upsertAction("a", map[string]any{"v": 2})}, []byte("t2")); err != nil {
		t.Fatal(err)
	}
	if err := b.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}

	if spy.callCount() != 1 {
		t.Fatalf("expected 1 flush, got %d", spy.callCount())
	}
	actions := spy.lastCall().actions
	if len(actions) != 1 {
		t.Fatalf("expected 1 deduped action, got %d", len(actions))
	}
	if actions[0].Attributes["v"] != 2 {
		t.Errorf("expected latest value 2, got %v", actions[0].Attributes["v"])
	}
}

func TestBatchDedupInsertThenDelete(t *testing.T) {
	spy := &flushSpy{}
	cfg := testConfig(9999, 60000)
	b := New(context.Background(), cfg, spy.fn())
	defer b.Close(context.Background())

	if err := b.Add(context.Background(), []transform.Action{upsertAction("a", map[string]any{"v": 1})}, []byte("t1")); err != nil {
		t.Fatal(err)
	}
	if err := b.Add(context.Background(), []transform.Action{deleteAction("a")}, []byte("t2")); err != nil {
		t.Fatal(err)
	}
	if err := b.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}

	actions := spy.lastCall().actions
	if len(actions) != 1 {
		t.Fatalf("expected 1 deduped action, got %d", len(actions))
	}
	if actions[0].Type != transform.ActionDelete {
		t.Errorf("expected ActionDelete, got %d", actions[0].Type)
	}
}

func TestBatchDedupKeyIncludesNamespace(t *testing.T) {
	spy := &flushSpy{}
	cfg := testConfig(9999, 60000)
	b := New(context.Background(), cfg, spy.fn())
	defer b.Close(context.Background())

	// A namespace transition emits a delete from the old namespace and an
	// upsert into the new one for the same document. Deduping on DocumentID
	// alone would drop the delete and leave a stale copy in the old namespace.
	del := deleteAction("a")
	del.Namespace = "tenant-old"
	ups := upsertAction("a", map[string]any{"v": 1})
	ups.Namespace = "tenant-new"

	if err := b.Add(context.Background(), []transform.Action{del}, []byte("t1")); err != nil {
		t.Fatal(err)
	}
	if err := b.Add(context.Background(), []transform.Action{ups}, []byte("t1")); err != nil {
		t.Fatal(err)
	}
	if err := b.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}

	actions := spy.lastCall().actions
	if len(actions) != 2 {
		t.Fatalf("expected 2 actions (one per namespace), got %d", len(actions))
	}
	if actions[0].Namespace != "tenant-old" || actions[0].Type != transform.ActionDelete {
		t.Errorf("actions[0] = %s/%d, want tenant-old/ActionDelete", actions[0].Namespace, actions[0].Type)
	}
	if actions[1].Namespace != "tenant-new" || actions[1].Type != transform.ActionUpsert {
		t.Errorf("actions[1] = %s/%d, want tenant-new/ActionUpsert", actions[1].Namespace, actions[1].Type)
	}
}

// TestBatchMergesCollidingActions checks how a later action for a queued
// (Namespace, DocumentID) combines with the earlier one. Turbopuffer ignores a
// patch to a document it does not have, so a patch cannot replace a queued
// upsert, and a patch carries only the fields its update changed, so it cannot
// replace a queued patch. Case names are the MongoDB operations behind the
// actions: insert and replace map to an upsert, update to a patch.
func TestBatchMergesCollidingActions(t *testing.T) {
	tests := []struct {
		name   string
		events [][]transform.Action // the actions of each Add, in order
		want   []transform.Action
	}{
		{
			name: "update after insert",
			events: [][]transform.Action{
				{{Type: transform.ActionUpsert, DocumentID: "a", ClusterTime: 1, Attributes: map[string]any{"x": 1, "y": 1, "z": 1}}},
				{{Type: transform.ActionPatch, DocumentID: "a", ClusterTime: 2, Attributes: map[string]any{"y": 2, "z": nil}}},
			},
			want: []transform.Action{
				{Type: transform.ActionUpsert, DocumentID: "a", ClusterTime: 2, Attributes: map[string]any{"x": 1, "y": 2, "z": nil}},
			},
		},
		{
			name: "update after update",
			events: [][]transform.Action{
				{{Type: transform.ActionPatch, DocumentID: "a", ClusterTime: 1, Attributes: map[string]any{"x": 1, "z": 1}}},
				{{Type: transform.ActionPatch, DocumentID: "a", ClusterTime: 2, Attributes: map[string]any{"y": 2, "z": nil}}},
			},
			want: []transform.Action{
				{Type: transform.ActionPatch, DocumentID: "a", ClusterTime: 2, Attributes: map[string]any{"x": 1, "y": 2, "z": nil}},
			},
		},
		{
			name: "update after delete",
			events: [][]transform.Action{
				{{Type: transform.ActionDelete, DocumentID: "a", ClusterTime: 1}},
				{{Type: transform.ActionPatch, DocumentID: "a", ClusterTime: 2, Attributes: map[string]any{"x": 2}}},
			},
			want: []transform.Action{
				{Type: transform.ActionDelete, DocumentID: "a", ClusterTime: 1},
			},
		},
		{
			// The upsert into the new namespace must survive the patch, or the
			// document ends up in neither namespace.
			name: "update after namespace transition",
			events: [][]transform.Action{
				{
					{Type: transform.ActionDelete, Namespace: "tenant-old", DocumentID: "a", ClusterTime: 1},
					{Type: transform.ActionUpsert, Namespace: "tenant-new", DocumentID: "a", ClusterTime: 1, Attributes: map[string]any{"x": 1, "y": 1}},
				},
				{{Type: transform.ActionPatch, Namespace: "tenant-new", DocumentID: "a", ClusterTime: 2, Attributes: map[string]any{"y": 2}}},
			},
			want: []transform.Action{
				{Type: transform.ActionDelete, Namespace: "tenant-old", DocumentID: "a", ClusterTime: 1},
				{Type: transform.ActionUpsert, Namespace: "tenant-new", DocumentID: "a", ClusterTime: 2, Attributes: map[string]any{"x": 1, "y": 2}},
			},
		},
		{
			name: "delete after update",
			events: [][]transform.Action{
				{{Type: transform.ActionPatch, DocumentID: "a", ClusterTime: 1, Attributes: map[string]any{"x": 1}}},
				{{Type: transform.ActionDelete, DocumentID: "a", ClusterTime: 2}},
			},
			want: []transform.Action{
				{Type: transform.ActionDelete, DocumentID: "a", ClusterTime: 2},
			},
		},
		{
			// A replace writes the whole document, so a field it dropped must
			// not survive from the insert.
			name: "replace after insert",
			events: [][]transform.Action{
				{{Type: transform.ActionUpsert, DocumentID: "a", ClusterTime: 1, Attributes: map[string]any{"x": 1, "y": 1}}},
				{{Type: transform.ActionUpsert, DocumentID: "a", ClusterTime: 2, Attributes: map[string]any{"x": 2}}},
			},
			want: []transform.Action{
				{Type: transform.ActionUpsert, DocumentID: "a", ClusterTime: 2, Attributes: map[string]any{"x": 2}},
			},
		},
		{
			// Only a patch keeps the earlier action's type.
			name: "replace after update",
			events: [][]transform.Action{
				{{Type: transform.ActionPatch, DocumentID: "a", ClusterTime: 1, Attributes: map[string]any{"x": 1}}},
				{{Type: transform.ActionUpsert, DocumentID: "a", ClusterTime: 2, Attributes: map[string]any{"x": 2, "y": 2}}},
			},
			want: []transform.Action{
				{Type: transform.ActionUpsert, DocumentID: "a", ClusterTime: 2, Attributes: map[string]any{"x": 2, "y": 2}},
			},
		},
		{
			// Only a patch is dropped after a delete.
			name: "insert after delete",
			events: [][]transform.Action{
				{{Type: transform.ActionDelete, DocumentID: "a", ClusterTime: 1}},
				{{Type: transform.ActionUpsert, DocumentID: "a", ClusterTime: 2, Attributes: map[string]any{"x": 2}}},
			},
			want: []transform.Action{
				{Type: transform.ActionUpsert, DocumentID: "a", ClusterTime: 2, Attributes: map[string]any{"x": 2}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spy := &flushSpy{}
			b := New(context.Background(), testConfig(9999, 60000), spy.fn())
			defer b.Close(context.Background())

			for i, actions := range tt.events {
				if err := b.Add(context.Background(), actions, []byte(fmt.Sprintf("t%d", i))); err != nil {
					t.Fatalf("Add(%d): %v", i, err)
				}
			}
			if err := b.Flush(context.Background()); err != nil {
				t.Fatal(err)
			}

			if got := spy.lastCall().actions; !reflect.DeepEqual(got, tt.want) {
				t.Errorf("flushed %+v\nwant %+v", got, tt.want)
			}
		})
	}
}

func TestBatchEventActionsFlushTogether(t *testing.T) {
	spy := &flushSpy{}
	// A count of 1 means the transition's delete alone reaches the threshold.
	cfg := testConfig(1, 60000)
	b := New(context.Background(), cfg, spy.fn())
	defer b.Close(context.Background())

	// If the delete flushed on its own, its flush would save the event's resume
	// token while the upsert was still pending. A crash before the next flush
	// would resume past the event and the upsert would never be written,
	// leaving the document in neither namespace.
	del := deleteAction("a")
	del.Namespace = "tenant-old"
	ups := upsertAction("a", map[string]any{"v": 1})
	ups.Namespace = "tenant-new"

	if err := b.Add(context.Background(), []transform.Action{del, ups}, []byte("t1")); err != nil {
		t.Fatal(err)
	}

	if spy.callCount() != 1 {
		t.Fatalf("event was split across %d flushes, want 1", spy.callCount())
	}
	call := spy.lastCall()
	if len(call.actions) != 2 {
		t.Fatalf("flushed %d actions, want 2 (delete and upsert)", len(call.actions))
	}
	if string(call.resumeToken) != "t1" {
		t.Errorf("resume token = %q, want %q", call.resumeToken, "t1")
	}
}

func TestBatchEmptyNoFlush(t *testing.T) {
	spy := &flushSpy{}
	cfg := testConfig(9999, 60000)
	b := New(context.Background(), cfg, spy.fn())
	defer b.Close(context.Background())

	if err := b.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if spy.callCount() != 0 {
		t.Errorf("expected 0 flush calls on empty batch, got %d", spy.callCount())
	}
}

func TestBatchPreservesInsertionOrder(t *testing.T) {
	spy := &flushSpy{}
	cfg := testConfig(9999, 60000)
	b := New(context.Background(), cfg, spy.fn())
	defer b.Close(context.Background())

	for _, id := range []string{"c", "a", "b"} {
		if err := b.Add(context.Background(), []transform.Action{smallUpsert(id)}, []byte("tok")); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}

	actions := spy.lastCall().actions
	want := []string{"c", "a", "b"}
	if len(actions) != len(want) {
		t.Fatalf("got %d actions, want %d", len(actions), len(want))
	}
	for i, a := range actions {
		if a.DocumentID != want[i] {
			t.Errorf("action[%d] = %q, want %q", i, a.DocumentID, want[i])
		}
	}
}

func TestBatchResumeTokenTracksLatest(t *testing.T) {
	spy := &flushSpy{}
	cfg := testConfig(9999, 60000)
	b := New(context.Background(), cfg, spy.fn())
	defer b.Close(context.Background())

	for i := range 3 {
		tok := []byte(fmt.Sprintf("token-%d", i))
		if err := b.Add(context.Background(), []transform.Action{smallUpsert(fmt.Sprintf("id-%d", i))}, tok); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}

	got := string(spy.lastCall().resumeToken)
	if got != "token-2" {
		t.Errorf("resume token = %q, want %q", got, "token-2")
	}
}

func TestBatchFlushErrorPropagated(t *testing.T) {
	flushErr := errors.New("write failed")
	spy := &flushSpy{err: flushErr}
	cfg := testConfig(1, 60000) // flush on every add

	b := New(context.Background(), cfg, spy.fn())
	defer b.Close(context.Background())

	err := b.Add(context.Background(), []transform.Action{smallUpsert("a")}, []byte("tok"))
	if !errors.Is(err, flushErr) {
		t.Errorf("expected flush error, got %v", err)
	}
}

func TestBatchEmptyAddReturnsFlushError(t *testing.T) {
	// A failed timer flush has no caller, so the next Add reports it and
	// consumeStream stops. That Add may carry an event that needs no write.
	// A count-triggered flush fails here instead, so the error is recorded
	// before Add returns; Add checks it the same way whichever flush failed.
	flushErr := errors.New("write failed")
	spy := &flushSpy{err: flushErr}
	b := New(context.Background(), testConfig(1, 60000), spy.fn())
	defer b.Close(context.Background())

	if err := b.Add(context.Background(), []transform.Action{smallUpsert("a")}, []byte("tok-a")); !errors.Is(err, flushErr) {
		t.Fatalf("Add(a) = %v, want the flush error", err)
	}

	if err := b.Add(context.Background(), nil, []byte("tok-noop")); !errors.Is(err, flushErr) {
		t.Errorf("Add(no actions) = %v, want the flush error", err)
	}
}

func TestBatchTimerFlushFailureDoesNotLoseActions(t *testing.T) {
	// A failed timer flush has no caller to return its error to. If the batcher
	// drops the batch and carries on, the next successful flush saves a later
	// resume token, and a restart never replays the dropped events.
	ctx := context.Background()
	failed := make(chan struct{})

	var mu sync.Mutex
	calls := 0
	delivered := map[string]bool{} // document IDs from successful flushes
	var savedTokens []string       // resume tokens from successful flushes

	b := New(ctx, testConfig(9999, 20), func(_ context.Context, actions []transform.Action, resumeToken []byte) error {
		mu.Lock()
		defer mu.Unlock()
		calls++
		if calls == 1 {
			close(failed)
			return errors.New("write failed")
		}
		for _, a := range actions {
			delivered[a.DocumentID] = true
		}
		savedTokens = append(savedTokens, string(resumeToken))
		return nil
	})
	defer b.Close(ctx)

	if err := b.Add(ctx, []transform.Action{smallUpsert("a")}, []byte("tok-a")); err != nil {
		t.Fatalf("Add(a): %v", err)
	}
	select {
	case <-failed:
	case <-time.After(2 * time.Second):
		t.Fatal("timer flush did not fire")
	}

	addErr := b.Add(ctx, []transform.Action{smallUpsert("b")}, []byte("tok-b"))
	flushErr := b.Flush(ctx)

	mu.Lock()
	defer mu.Unlock()
	if slices.Contains(savedTokens, "tok-b") && !delivered["a"] {
		t.Errorf("saved resume token %q without delivering %q from the failed timer flush", "tok-b", "a")
	}
	if !delivered["a"] && addErr == nil && flushErr == nil {
		t.Error("failed timer flush was neither retried nor reported by a later Add or Flush")
	}
}

func TestBatchTimerLeavesBatchForCloseAfterCancel(t *testing.T) {
	// At shutdown the run context is cancelled before Close makes its final
	// flush. A timer that fires in between must not drain the batch: its flush
	// would fail on the cancelled context, Close would find nothing left to
	// flush, and the batch's resume token would never be saved.
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var saved []string // read only after Close, once flushLoop has exited
		b := New(ctx, testConfig(9999, 50), func(ctx context.Context, _ []transform.Action, resumeToken []byte) error {
			// Like a real write, fail on a cancelled context.
			if err := ctx.Err(); err != nil {
				return err
			}
			saved = append(saved, string(resumeToken))
			return nil
		})

		if err := b.Add(context.Background(), []transform.Action{smallUpsert("a")}, []byte("tok")); err != nil {
			t.Fatal(err)
		}
		cancel()
		time.Sleep(time.Second) // well past the flush interval

		if err := b.Close(context.Background()); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if !slices.Equal(saved, []string{"tok"}) {
			t.Errorf("saved resume tokens %q, want %q", saved, []string{"tok"})
		}
	})
}

func TestBatchReusableAfterFlush(t *testing.T) {
	spy := &flushSpy{}
	cfg := testConfig(2, 60000) // flush every 2

	b := New(context.Background(), cfg, spy.fn())
	defer b.Close(context.Background())

	// First batch: 2 actions → auto flush.
	for i := range 2 {
		if err := b.Add(context.Background(), []transform.Action{smallUpsert(fmt.Sprintf("a-%d", i))}, []byte("t1")); err != nil {
			t.Fatal(err)
		}
	}
	if spy.callCount() != 1 {
		t.Fatalf("expected 1 flush after first batch, got %d", spy.callCount())
	}
	if got := len(spy.call(0).actions); got != 2 {
		t.Errorf("first flush: got %d actions, want 2", got)
	}

	// Second batch: 1 action, manual flush.
	if err := b.Add(context.Background(), []transform.Action{smallUpsert("b-0")}, []byte("t2")); err != nil {
		t.Fatal(err)
	}
	if err := b.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if spy.callCount() != 2 {
		t.Fatalf("expected 2 total flushes, got %d", spy.callCount())
	}
	if got := len(spy.call(1).actions); got != 1 {
		t.Errorf("second flush: got %d actions, want 1", got)
	}
}

// TestConcurrentFlushSerialized proves that flushFn must not be called
// concurrently. The timer goroutine and the count-threshold path in Add
// can both call flushFn outside the mutex — two concurrent flushes of the
// same collection. Everything else (lost errors, token regression, data
// loss) follows from that.
//
// This test should FAIL on code that calls flushFn from both the timer
// goroutine and the Add goroutine, and PASS once flushes are serialized.
func TestConcurrentFlushSerialized(t *testing.T) {
	var concurrent atomic.Int32
	var maxConc atomic.Int32

	cfg := testConfig(2, 1) // count=2, interval=1ms
	b := New(context.Background(), cfg, func(ctx context.Context, actions []transform.Action, resumeToken []byte) error {
		cur := concurrent.Add(1)
		defer concurrent.Add(-1)

		// Update high-water mark.
		for {
			old := maxConc.Load()
			if cur <= old || maxConc.CompareAndSwap(old, cur) {
				break
			}
		}

		// Hold the flush open long enough for the other goroutine to enter.
		time.Sleep(50 * time.Millisecond)
		return nil
	})
	defer b.Close(context.Background())

	// Add one event — starts the 1ms timer.
	if err := b.Add(context.Background(), []transform.Action{smallUpsert("a")}, []byte("tok-old")); err != nil {
		t.Fatal(err)
	}

	// Let the timer fire and enter flushFn (sleeping 50ms inside).
	time.Sleep(10 * time.Millisecond)

	// Add a second event — hits count=2 threshold, triggering a
	// synchronous flush from the Add goroutine.
	if err := b.Add(context.Background(), []transform.Action{smallUpsert("b")}, []byte("tok-new")); err != nil {
		t.Fatal(err)
	}

	// Wait for both flushes to finish.
	time.Sleep(200 * time.Millisecond)

	if mc := maxConc.Load(); mc > 1 {
		t.Fatalf("flushFn called concurrently (max in-flight = %d), want serialized (max = 1)", mc)
	}
}

func TestCloseFlushesRemaining(t *testing.T) {
	spy := &flushSpy{}
	cfg := testConfig(9999, 60000)
	b := New(context.Background(), cfg, spy.fn())

	if err := b.Add(context.Background(), []transform.Action{smallUpsert("a")}, []byte("tok")); err != nil {
		t.Fatal(err)
	}

	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	if spy.callCount() != 1 {
		t.Fatalf("expected Close to flush remaining, got %d calls", spy.callCount())
	}
	if got := len(spy.lastCall().actions); got != 1 {
		t.Errorf("flushed %d actions, want 1", got)
	}
}

func TestCloseThenAddReturnsError(t *testing.T) {
	spy := &flushSpy{}
	cfg := testConfig(9999, 60000)
	b := New(context.Background(), cfg, spy.fn())

	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	err := b.Add(context.Background(), []transform.Action{smallUpsert("a")}, []byte("tok"))
	if err == nil {
		t.Fatal("expected error from Add after Close")
	}
}

func TestCloseIdempotent(t *testing.T) {
	spy := &flushSpy{}
	cfg := testConfig(9999, 60000)
	b := New(context.Background(), cfg, spy.fn())

	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// TestCloseWaitsForInflightFlush verifies that Close blocks until a
// timer-initiated flush completes. Without this guarantee, the caller
// can tear down connections while flushFn is still writing.
func TestCloseWaitsForInflightFlush(t *testing.T) {
	var inFlight atomic.Int32

	cfg := testConfig(9999, 1) // 1ms timer, high count so only timer triggers
	b := New(context.Background(), cfg, func(ctx context.Context, actions []transform.Action, resumeToken []byte) error {
		inFlight.Add(1)
		defer inFlight.Add(-1)
		time.Sleep(100 * time.Millisecond) // simulate slow Turbopuffer write
		return nil
	})

	// Add an event — starts the 1ms timer.
	if err := b.Add(context.Background(), []transform.Action{smallUpsert("a")}, []byte("tok")); err != nil {
		t.Fatal(err)
	}

	// Let the timer fire and enter flushFn.
	time.Sleep(10 * time.Millisecond)

	// Close must wait for the in-flight flush to finish.
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	// After Close returns, no flush should still be running.
	if n := inFlight.Load(); n != 0 {
		t.Fatalf("flushFn still in-flight after Close returned (count = %d)", n)
	}
}
