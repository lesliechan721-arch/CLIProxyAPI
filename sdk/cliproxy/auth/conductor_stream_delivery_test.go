package auth

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	coreusage "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
)

type deliveryReconcileResultHook struct {
	NoopHook
	results chan Result
}

func (h *deliveryReconcileResultHook) OnResult(_ context.Context, result Result) {
	select {
	case h.results <- result:
	default:
	}
}

func TestWrapStreamResultFragmentedTerminalChunkReconcilesOnEarlyCancel(t *testing.T) {
	hook := &deliveryReconcileResultHook{results: make(chan Result, 4)}
	manager := NewManager(nil, nil, hook)
	auth := &Auth{ID: "auth-fragmented-terminal", Provider: "plugin-provider", Status: StatusActive}

	deliveryCtx, finishDelivery := coreusage.WithStreamDelivery(context.Background())
	ctx, cancel := context.WithCancel(deliveryCtx)
	defer cancel()

	remaining := make(chan cliproxyexecutor.StreamChunk, 3)
	remaining <- cliproxyexecutor.StreamChunk{
		Payload: []byte("event: response.completed\ndata: {\"type\":\"response."),
	}
	remaining <- cliproxyexecutor.StreamChunk{
		Payload: []byte("completed\",\"response\":{\"id\":\"resp_frag_1\",\"status\":\"completed\"}}\n\n"),
	}
	// Keep remaining open after the fragmented terminal chunks to simulate upstream
	// teardown lag while downstream completes early.

	res := manager.wrapStreamResultWithCancel(
		ctx,
		auth,
		"plugin-provider",
		"test-model",
		"test-model",
		nil,
		nil,
		remaining,
		OAuthModelAliasResult{},
		true,
		cliproxyexecutor.Options{Stream: true},
		1,
		nil,
	)

	for range 2 {
		select {
		case chunk, ok := <-res.Chunks:
			if !ok || len(chunk.Payload) == 0 {
				t.Fatalf("unexpected chunk = (%+v, ok=%v)", chunk, ok)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out reading fragmented terminal chunks")
		}
	}

	// Downstream reassembled response.completed, delivered it, and cancels early.
	finishDelivery(nil)
	cancel()

	for range res.Chunks {
	}

	select {
	case recorded := <-hook.results:
		if !recorded.Success || !recorded.CompletedResponse || recorded.AuthID != auth.ID {
			t.Fatalf("recorded result = %+v, want Success=true CompletedResponse=true AuthID=%q", recorded, auth.ID)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for recordExecutionResult after fragmented terminal chunk")
	}
}

func TestStreamCompletionTrackerFragments(t *testing.T) {
	t.Run("split_with_trailing_newline", func(t *testing.T) {
		var tracker streamCompletionTracker
		comp, incomp := tracker.Observe([]byte("dat"))
		if comp || incomp {
			t.Fatalf("fragment 1 = (%v, %v), want (false, false)", comp, incomp)
		}
		comp, incomp = tracker.Observe([]byte("a: {\"type\":\"response."))
		if comp || incomp {
			t.Fatalf("fragment 2 = (%v, %v), want (false, false)", comp, incomp)
		}
		comp, incomp = tracker.Observe([]byte("completed\",\"response\":{\"status\":\"completed\"}}\n\n"))
		if !comp || incomp {
			t.Fatalf("fragment 3 = (%v, %v), want (true, false)", comp, incomp)
		}
	})

	t.Run("split_without_trailing_newline", func(t *testing.T) {
		var tracker streamCompletionTracker
		comp, incomp := tracker.Observe([]byte("data: {\"type\":\"response."))
		if comp || incomp {
			t.Fatalf("fragment 1 = (%v, %v), want (false, false)", comp, incomp)
		}
		comp, incomp = tracker.Observe([]byte("completed\",\"response\":{\"status\":\"completed\"}}"))
		if !comp || incomp {
			t.Fatalf("fragment 2 = (%v, %v), want (true, false)", comp, incomp)
		}
	})

	t.Run("split_incomplete_terminal", func(t *testing.T) {
		var tracker streamCompletionTracker
		comp, incomp := tracker.Observe([]byte("data: {\"type\":\"response.in"))
		if comp || incomp {
			t.Fatalf("fragment 1 = (%v, %v), want (false, false)", comp, incomp)
		}
		comp, incomp = tracker.Observe([]byte("complete\",\"response\":{\"status\":\"incomplete\"}}\n"))
		if comp || !incomp {
			t.Fatalf("fragment 2 = (%v, %v), want (false, true)", comp, incomp)
		}
	})
}

func TestWrapStreamResultIncompleteTerminalReconcilesOnEarlyCancel(t *testing.T) {
	hook := &deliveryReconcileResultHook{results: make(chan Result, 4)}
	manager := NewManager(nil, nil, hook)
	auth := &Auth{ID: "auth-incomplete-terminal", Provider: "plugin-provider", Status: StatusActive}

	deliveryCtx, finishDelivery := coreusage.WithStreamDelivery(context.Background())
	ctx, cancel := context.WithCancel(deliveryCtx)
	defer cancel()

	remaining := make(chan cliproxyexecutor.StreamChunk, 2)
	remaining <- cliproxyexecutor.StreamChunk{
		Payload: []byte("event: response.incomplete\ndata: {\"type\":\"response.incomplete\",\"response\":{\"id\":\"resp_inc_1\",\"status\":\"incomplete\"}}\n\n"),
	}

	res := manager.wrapStreamResultWithCancel(
		ctx,
		auth,
		"plugin-provider",
		"test-model",
		"test-model",
		nil,
		nil,
		remaining,
		OAuthModelAliasResult{},
		true,
		cliproxyexecutor.Options{Stream: true},
		1,
		nil,
	)

	select {
	case chunk, ok := <-res.Chunks:
		if !ok || len(chunk.Payload) == 0 {
			t.Fatalf("unexpected chunk = (%+v, ok=%v)", chunk, ok)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out reading response.incomplete chunk")
	}

	// Downstream delivered response.incomplete and acknowledged delivery with nil
	// before the upstream stream reached EOF.
	finishDelivery(nil)
	cancel()

	for range res.Chunks {
	}

	select {
	case recorded := <-hook.results:
		if !recorded.Success || recorded.CompletedResponse || recorded.AuthID != auth.ID {
			t.Fatalf("recorded result = %+v, want Success=true CompletedResponse=false AuthID=%q", recorded, auth.ID)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for recordExecutionResult after delivered response.incomplete")
	}
}

func TestExecuteStreamDeliversTerminalErrorBeforeDisconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		manager := NewManager(nil, &FillFirstSelector{}, nil)
		const provider, model = "stream-delivery", "stream-delivery-model"
		registerRetryRoundLocalAuths(t, manager, provider, model, map[string]int{"stream-delivery-auth": 0})
		ctx, cancel := context.WithCancel(cliproxyexecutor.WithDownstreamWebsocket(t.Context()))
		defer cancel()
		want := errors.New("upstream terminal error")
		manager.RegisterExecutor(&customStreamMockExecutor{
			identifier: provider,
			streamFn: func(ctx context.Context, _ *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
				if !cliproxyexecutor.DeferStreamErrorNotification(ctx, cancel) {
					t.Fatal("disconnect notification was not deferred")
				}
				chunks := make(chan cliproxyexecutor.StreamChunk, 2)
				chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("output")}
				chunks <- cliproxyexecutor.StreamChunk{Err: want}
				close(chunks)
				return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
			},
		})

		stream, errStream := manager.ExecuteStream(ctx, []string{provider}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{Stream: true})
		if errStream != nil {
			t.Fatal(errStream)
		}
		if first := <-stream.Chunks; string(first.Payload) != "output" {
			t.Fatalf("first chunk = %+v", first)
		}
		synctest.Wait()
		if ctx.Err() != nil {
			t.Fatal("disconnect canceled the stream before terminal error delivery")
		}
		if got := manager.InFlightSnapshot().InFlight; got != 1 {
			t.Fatalf("in-flight requests before terminal error delivery = %d, want 1", got)
		}
		if final, ok := <-stream.Chunks; !ok || !errors.Is(final.Err, want) {
			t.Fatalf("final chunk = %+v, open=%t", final, ok)
		}
		for range stream.Chunks {
		}
		if ctx.Err() != context.Canceled || manager.InFlightSnapshot().InFlight != 0 {
			t.Fatal("stream end did not notify the disconnect and release the in-flight count")
		}
	})
}

func TestStreamErrorDeliverySurvivesDisconnectCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ctx, finish := cliproxyexecutor.WithStreamErrorDelivery(ctx)
	notified := make(chan struct{})
	cliproxyexecutor.DeferStreamErrorNotification(ctx, func() {
		cancel()
		close(notified)
	})
	want := errors.New("upstream terminal error")
	source := make(chan cliproxyexecutor.StreamChunk, 2)
	source <- cliproxyexecutor.StreamChunk{Payload: []byte("output")}
	source <- cliproxyexecutor.StreamChunk{Err: want}
	close(source)
	result := wrapStreamErrorDelivery(ctx, &cliproxyexecutor.StreamResult{Chunks: source}, finish)
	first := <-result.Chunks
	if string(first.Payload) != "output" {
		t.Fatalf("first chunk = %+v", first)
	}
	select {
	case <-notified:
		t.Fatal("disconnect was notified before final error delivery")
	default:
	}
	final, ok := <-result.Chunks
	if !ok || !errors.Is(final.Err, want) {
		t.Fatalf("final chunk = %+v, open=%t", final, ok)
	}
	for range result.Chunks {
	}
	select {
	case <-notified:
	default:
		t.Fatal("disconnect was not notified after final error delivery")
	}
}

func TestStreamErrorDeliveryCancellationFinishesLateNotification(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	ctx, finish := cliproxyexecutor.WithStreamErrorDelivery(ctx)
	source := make(chan cliproxyexecutor.StreamChunk)
	result := wrapStreamErrorDelivery(ctx, &cliproxyexecutor.StreamResult{Chunks: source}, finish)
	cancel()
	for range result.Chunks {
	}
	close(source)
	notified := false
	cliproxyexecutor.DeferStreamErrorNotification(ctx, func() { notified = true })
	if !notified {
		t.Fatal("canceled delivery retained a late disconnect notification")
	}
}
