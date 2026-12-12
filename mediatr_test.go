// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

package mediatr

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type pingRequest struct {
	Suffix string
}

// stubPingHandler is a request handler stub: it returns the given result
// and records every received request.
type stubPingHandler struct {
	res   string
	err   error
	calls []pingRequest
}

func (s *stubPingHandler) Handle(_ context.Context, r pingRequest) (string, error) {
	s.calls = append(s.calls, r)

	return s.res, s.err
}

type orderNotification struct {
	OrderID int
}

type orderShippedNotification struct {
	OrderID int
}

// stubNotificationHandler is a notification handler stub.
type stubNotificationHandler struct {
	name  string
	err   error
	log   *[]string
	calls []orderNotification
}

func (s *stubNotificationHandler) Handle(_ context.Context, n orderNotification) error {
	s.calls = append(s.calls, n)
	if s.log != nil {
		*s.log = append(*s.log, s.name)
	}

	return s.err
}

// newMediatorWith returns a mediator with a registered request handler.
func newMediatorWith[TRequest, TResponse any](
	t *testing.T,
	handler RequestHandler[TRequest, TResponse],
) Mediator {
	t.Helper()

	mtr, err := New(WithRequestHandler[TRequest, TResponse](handler))
	mustNoError(t, err)

	return mtr
}

// senderOnly carries the single Send method: a compile-time proof that Send
// accepts a value without the full Mediator.
type senderOnly struct {
	answer string
}

func (s senderOnly) Send(context.Context, any) (any, error) { return s.answer, nil }

// publisherOnly carries the single Publish method: a compile-time proof that
// Publish accepts a value without the full Mediator.
type publisherOnly struct{}

func (publisherOnly) Publish(context.Context, ...any) error { return nil }

func TestMediator_Send(t *testing.T) {
	t.Run("accepts a Send-only mediator", func(t *testing.T) {
		// Given: a value carrying the Send method alone, not the full Mediator.
		only := senderOnly{answer: "pong"}

		// When
		answer, err := Send[pingRequest, string](context.Background(), only, pingRequest{})

		// Then: the narrow capability is enough to dispatch.
		mustNoError(t, err)
		mustEqual(t, "pong", answer)
	})

	t.Run("returns handler result", func(t *testing.T) {
		// Given
		handler := &stubPingHandler{res: "pong!"}
		mtr := newMediatorWith[pingRequest, string](t, handler)

		// When
		res, err := Send[pingRequest, string](context.Background(), mtr, pingRequest{Suffix: "!"})

		// Then
		mustNoError(t, err)
		mustEqual(t, "pong!", res)
		mustLen(t, handler.calls, 1)
	})

	t.Run("returns error when caller response type differs from registered", func(t *testing.T) {
		// Given: the handler is registered with a string response.
		handler := &stubPingHandler{res: "pong!"}
		mtr := newMediatorWith[pingRequest, string](t, handler)

		// When: the caller states a different response type.
		res, err := Send[pingRequest, int](context.Background(), mtr, pingRequest{Suffix: "!"})

		// Then: the handler has already run: the mismatch is caught at the result assertion.
		mustZero(t, res)
		mustError(t, err)
		mustContains(t, err.Error(), "want int")
		mustLen(t, handler.calls, 1)
	})

	t.Run("propagates context to handler", func(t *testing.T) {
		// Given
		type ctxKey struct{}

		var got any

		mtr, err := New(WithRequestFunc(
			func(ctx context.Context, _ pingRequest) (string, error) {
				got = ctx.Value(ctxKey{})

				return "ok", nil
			}))
		mustNoError(t, err)

		// When
		ctx := context.WithValue(context.Background(), ctxKey{}, "v")
		_, err = Send[pingRequest, string](ctx, mtr, pingRequest{})

		// Then
		mustNoError(t, err)
		mustEqual(t, "v", got)
	})

	t.Run("does not call handler with canceled context", func(t *testing.T) {
		// Given
		handler := &stubPingHandler{res: "pong"}
		mtr := newMediatorWith[pingRequest, string](t, handler)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		// When
		_, err := Send[pingRequest, string](ctx, mtr, pingRequest{})

		// Then
		mustErrorIs(t, err, context.Canceled)
		mustEmpty(t, handler.calls)
	})

	t.Run("skips handler when decorator short-circuits", func(t *testing.T) {
		// Given: a send decorator that answers without dispatching.
		handler := &stubPingHandler{res: "pong"}

		errValidation := errors.New("validation failed")

		mtr, err := New(
			WithRequestHandler[pingRequest, string](handler),
			WithSendDecorator(
				func(next Sender) Sender {
					return senderFunc(func(context.Context, any) (any, error) {
						return nil, errValidation
					})
				}),
		)
		mustNoError(t, err)

		// When
		_, err = Send[pingRequest, string](context.Background(), mtr, pingRequest{})

		// Then
		mustErrorIs(t, err, errValidation)
		mustEmpty(t, handler.calls)
	})

	t.Run("propagates request to decorators", func(t *testing.T) {
		// Given
		var seen pingRequest

		mtr, err := New(
			WithRequestHandler[pingRequest, string](&stubPingHandler{res: "pong"}),
			WithSendDecorator(
				func(next Sender) Sender {
					return senderFunc(func(ctx context.Context, request any) (any, error) {
						seen = request.(pingRequest)

						return next.Send(ctx, request)
					})
				}),
		)
		mustNoError(t, err)

		// When
		_, err = Send[pingRequest, string](context.Background(), mtr, pingRequest{Suffix: "?"})

		// Then
		mustNoError(t, err)
		mustEqual(t, pingRequest{Suffix: "?"}, seen)
	})

	t.Run("decorator can replace request with a copy", func(t *testing.T) {
		// Given: the decorator modifies the request: the handler receives a copy.
		handler := &stubPingHandler{res: "pong"}

		mtr, err := New(
			WithRequestHandler[pingRequest, string](handler),
			WithSendDecorator(
				func(next Sender) Sender {
					return senderFunc(func(ctx context.Context, request any) (any, error) {
						req := request.(pingRequest)
						req.Suffix = req.Suffix + "!"

						return next.Send(ctx, req)
					})
				}),
		)
		mustNoError(t, err)

		// When
		res, err := Send[pingRequest, string](context.Background(), mtr, pingRequest{Suffix: "?"})

		// Then: the handler received the modified copy, the response traveled through.
		mustNoError(t, err)
		mustEqual(t, "pong", res)
		mustEqual(t, []pingRequest{{Suffix: "?!"}}, handler.calls)
	})

	t.Run("fails when decorator passes wrong request type", func(t *testing.T) {
		// Given: the decorator passes a request of a different type to the handler.
		mtr, err := New(
			WithRequestHandler[pingRequest, string](&stubPingHandler{res: "pong"}),
			WithSendDecorator(
				func(next Sender) Sender {
					return senderFunc(func(ctx context.Context, _ any) (any, error) {
						return next.Send(ctx, "not a pingRequest")
					})
				}),
		)
		mustNoError(t, err)

		// When
		_, err = Send[pingRequest, string](context.Background(), mtr, pingRequest{})

		// Then: the lookup runs by the passed type: a foreign type finds no handler.
		mustContains(t, err.Error(), "handler not registered")
		mustContains(t, err.Error(), "string")
	})

	t.Run("fails when handler is not registered", func(t *testing.T) {
		// Given
		mtr, err := New()
		mustNoError(t, err)

		// When
		_, err = Send[pingRequest, string](context.Background(), mtr, pingRequest{})

		// Then
		mustContains(t, err.Error(), "handler not registered")
	})

	t.Run("is safe for concurrent use", func(t *testing.T) {
		// Given
		var (
			mu    sync.Mutex
			calls int
		)

		mtr, err := New(
			WithRequestFunc(
				func(context.Context, pingRequest) (string, error) {
					mu.Lock()
					defer mu.Unlock()

					calls++

					return "pong!", nil
				}),
		)
		mustNoError(t, err)

		// When
		const goroutines = 16

		results := make([]string, goroutines)

		var wg sync.WaitGroup
		for i := range goroutines {
			wg.Add(1)
			go func() {
				defer wg.Done()

				res, err := Send[pingRequest, string](context.Background(), mtr, pingRequest{})
				if err == nil {
					results[i] = res
				}
			}()
		}

		wg.Wait()

		// Then
		mustEqual(t, goroutines, calls)

		for _, res := range results {
			mustEqual(t, "pong!", res)
		}
	})

	t.Run("returns zero response when handler returns nil", func(t *testing.T) {
		// Given: the recommended way to declare a request without a result:
		// TResponse = any and a nil return.
		mtr, err := New(WithRequestFunc(
			func(context.Context, pingRequest) (any, error) {
				return nil, nil
			}))
		mustNoError(t, err)

		// When
		res, err := Send[pingRequest, any](context.Background(), mtr, pingRequest{})

		// Then
		mustNoError(t, err)
		mustNil(t, res)
	})
}

func TestMediator_Publish(t *testing.T) {
	t.Run("accepts a Publish-only mediator", func(t *testing.T) {
		// Given: a value carrying the Publish method alone, not the full Mediator.
		only := publisherOnly{}

		// When
		err := Publish(context.Background(), only, orderNotification{})

		// Then: the narrow capability is enough to publish.
		mustNoError(t, err)
	})

	t.Run("runs all handlers in registration order", func(t *testing.T) {
		// Given
		var log []string

		first := &stubNotificationHandler{name: "first", log: &log}
		second := &stubNotificationHandler{name: "second", log: &log}

		mtr, err := New(
			WithNotificationHandler(first),
			WithNotificationHandler(second),
		)
		mustNoError(t, err)

		// When
		err = Publish(context.Background(), mtr, orderNotification{OrderID: 7})

		// Then
		mustNoError(t, err)
		mustEqual(t, []string{"first", "second"}, log)
		mustLen(t, first.calls, 1)
		mustEqual(t, 7, first.calls[0].OrderID)
	})

	t.Run("stops on first handler error by default", func(t *testing.T) {
		// Given: the fail-fast strategy: the handler after the failing one does not run.
		errA := errors.New("handler a failed")
		errB := errors.New("handler b failed")

		var log []string

		ok := &stubNotificationHandler{name: "ok", log: &log}
		failedA := &stubNotificationHandler{name: "a", err: errA, log: &log}
		failedB := &stubNotificationHandler{name: "b", err: errB, log: &log}

		mtr, err := New(
			WithNotificationHandler(ok),
			WithNotificationHandler(failedA),
			WithNotificationHandler(failedB),
		)
		mustNoError(t, err)

		// When
		err = Publish(context.Background(), mtr, orderNotification{OrderID: 1})

		// Then: the error of the first failing handler is returned.
		mustErrorIs(t, err, errA)
		mustNotErrorIs(t, err, errB)
		mustEqual(t, []string{"ok", "a"}, log)
	})

	t.Run("is a no-op without handlers", func(t *testing.T) {
		// Given: a notification does not have to have subscribers.
		mtr, err := New()
		mustNoError(t, err)

		// When
		err = Publish(context.Background(), mtr, orderNotification{})

		// Then
		mustNoError(t, err)
	})

	t.Run("publishes multiple notifications in order", func(t *testing.T) {
		// Given
		created := &stubNotificationHandler{}

		mtr, err := New(WithNotificationHandler(created))
		mustNoError(t, err)

		// When
		err = Publish(context.Background(), mtr,
			orderNotification{OrderID: 1}, orderNotification{OrderID: 2})

		// Then: notifications are delivered in the order given.
		mustNoError(t, err)
		mustEqual(t, []orderNotification{{OrderID: 1}, {OrderID: 2}}, created.calls)
	})

	t.Run("empty publish is a no-op", func(t *testing.T) {
		// Given: no handlers, no notifications.
		mtr, err := New()
		mustNoError(t, err)

		// When
		err = Publish[orderNotification](context.Background(), mtr)

		// Then
		mustNoError(t, err)
	})

	t.Run("stops on first failed notification by default", func(t *testing.T) {
		// Given: the handler always fails.
		errBoom := errors.New("boom")

		mtr, err := New(WithNotificationHandler(&stubNotificationHandler{err: errBoom}))
		mustNoError(t, err)

		// When
		err = Publish(context.Background(), mtr,
			orderNotification{OrderID: 1}, orderNotification{OrderID: 2})

		// Then: the second notification is not delivered.
		mustErrorIs(t, err, errBoom)
	})

	t.Run("returns the context error on a cancelled context", func(t *testing.T) {
		// Given: a subscriber and an already cancelled context.
		subscriber := &stubNotificationHandler{}

		mtr, err := New(WithNotificationHandler(subscriber))
		mustNoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		// When: the publication on the cancelled context.
		err = mtr.Publish(ctx, orderNotification{OrderID: 1})

		// Then: the publish error wraps the context error, the subscriber
		// stays silent.
		mustErrorIs(t, err, context.Canceled)
		mustEmpty(t, subscriber.calls)
	})

	t.Run("skips nil notifications", func(t *testing.T) {
		// Given: a subscriber expecting typed notifications only.
		created := &stubNotificationHandler{}

		mtr, err := New(WithNotificationHandler(created))
		mustNoError(t, err)

		// When: a nil notification travels beside a typed one.
		err = Publish[any](context.Background(), mtr,
			nil, orderNotification{OrderID: 7})

		// Then: the nil entry is skipped, the typed one is delivered.
		mustNoError(t, err)
		mustEqual(t, []orderNotification{{OrderID: 7}}, created.calls)
	})

	t.Run("dispatches runtime-typed events through the Publish method", func(t *testing.T) {
		// Given
		created := &stubNotificationHandler{name: "created"}

		mtr, err := New(WithNotificationHandler(created))
		mustNoError(t, err)

		// When: events arrive as any: their types are known only at runtime.
		events := []any{orderNotification{OrderID: 7}}

		err = mtr.Publish(context.Background(), events...)

		// Then
		mustNoError(t, err)
		mustLen(t, created.calls, 1)
		mustEqual(t, 7, created.calls[0].OrderID)
	})

	t.Run("skips events without subscribers", func(t *testing.T) {
		// Given: a second event type without subscribers: delivery is silent, without an error.
		created := &stubNotificationHandler{name: "created"}

		mtr, err := New(WithNotificationHandler(created))
		mustNoError(t, err)

		// When
		err = mtr.Publish(context.Background(),
			orderNotification{OrderID: 1},
			orderShippedNotification{OrderID: 2},
		)

		// Then: the subscribed event is delivered, the unsubscribed one is skipped.
		mustNoError(t, err)
		mustLen(t, created.calls, 1)
	})

	t.Run("stops on first handler error across events by default", func(t *testing.T) {
		// Given: the fail-fast strategy: the remaining events are not published.
		errA := errors.New("handler a failed")

		var log []string

		ok := &stubNotificationHandler{name: "ok", log: &log}
		failed := &stubNotificationHandler{name: "a", err: errA, log: &log}

		mtr, err := New(
			WithNotificationHandler(ok),
			WithNotificationHandler(failed),
		)
		mustNoError(t, err)

		// When
		err = mtr.Publish(context.Background(),
			orderNotification{OrderID: 1},
			orderShippedNotification{OrderID: 2},
		)

		// Then
		mustErrorIs(t, err, errA)
		mustEqual(t, []string{"ok", "a"}, log)
	})

	t.Run("ignores nil events", func(t *testing.T) {
		// Given: one live subscriber.
		created := &stubNotificationHandler{name: "created"}

		mtr, err := New(WithNotificationHandler(created))
		mustNoError(t, err)

		// When: a publish carries a nil event among the real ones.
		err = mtr.Publish(context.Background(), nil, orderNotification{OrderID: 3})

		// Then: the nil causes no panic, and the real event is delivered.
		mustNoError(t, err)
		mustLen(t, created.calls, 1)
	})
}

func TestNew(t *testing.T) {
	t.Run("rejects nil handlers", func(t *testing.T) {
		// Given: nil instead of a handler is the whole input.

		// When: every registration option receives its nil.
		_, errHandler := New(WithRequestHandler[pingRequest, string](nil))
		_, errFunc := New(WithRequestFunc[pingRequest, string](nil))
		_, errNotification := New(WithNotificationHandler[orderNotification](nil))
		_, errNotificationFunc := New(WithNotificationFunc[orderNotification](nil))

		// Then: every option reports errNilHandler.
		mustErrorIs(t, errHandler, errNilHandler)
		mustErrorIs(t, errFunc, errNilHandler)
		mustErrorIs(t, errNotification, errNilHandler)
		mustErrorIs(t, errNotificationFunc, errNilHandler)
	})

	t.Run("rejects nil middleware", func(t *testing.T) {
		// Given: nil instead of a pipeline stage is the whole input.

		// When
		_, err := New(WithMiddleware(nil))

		// Then
		mustErrorIs(t, err, errNilMiddleware)
	})

	t.Run("rejects duplicate request handler", func(t *testing.T) {
		// Given: two handlers for one request type.
		first := WithRequestHandler[pingRequest, string](&stubPingHandler{res: "first"})
		second := WithRequestHandler[pingRequest, string](&stubPingHandler{res: "second"})

		// When
		_, err := New(first, second)

		// Then: the error points at both the first and the duplicate call.
		mustContains(t, err.Error(), "already registered")
		mustContains(t, err.Error(), "first: WithRequestHandler created at")
		mustContains(t, err.Error(), "duplicate: WithRequestHandler created at")
		mustContains(t, err.Error(), "mediatr_test.go")
	})

	t.Run("rejects duplicate registered by different options", func(t *testing.T) {
		// Given: two handlers for one request type registered by different
		// options: the key is the request type, the method of registration does not matter.
		byHandler := WithRequestHandler[pingRequest, string](&stubPingHandler{res: "first"})
		byFunc := WithRequestFunc[pingRequest, string]((&stubPingHandler{res: "second"}).Handle)

		// When
		_, err := New(byHandler, byFunc)

		// Then: both options are named with their places.
		mustContains(t, err.Error(), "already registered")
		mustContains(t, err.Error(), "first: WithRequestHandler created at")
		mustContains(t, err.Error(), "duplicate: WithRequestFunc created at")
	})

	t.Run("includes option creation site in error", func(t *testing.T) {
		// Given: a nil handler passed to an option.
		option := WithRequestHandler[pingRequest, string](nil)

		// When
		_, err := New(option)

		// Then: the error text contains the option name and its creation site.
		mustErrorIs(t, err, errNilHandler)
		mustContains(t, err.Error(), "WithRequestHandler created at")
		mustContains(t, err.Error(), "mediatr_test.go")
	})

	t.Run("keeps first handler working after duplicate rejected", func(t *testing.T) {
		// Given: the duplicate registration is rejected and yields no mediator.
		mtr, err := New(
			WithRequestHandler[pingRequest, string](&stubPingHandler{res: "first"}),
			WithRequestHandler[pingRequest, string](&stubPingHandler{res: "second"}),
		)
		mustContains(t, err.Error(), "already registered")
		mustNil(t, mtr)

		// When: the same wiring without the duplicate.
		mtr, err = New(WithRequestHandler[pingRequest, string](&stubPingHandler{res: "first"}))
		mustNoError(t, err)

		// Then: the first handler dispatches.
		res, err := Send[pingRequest, string](context.Background(), mtr, pingRequest{})
		mustNoError(t, err)
		mustEqual(t, "first", res)
	})
}

func TestMediator_Nil(t *testing.T) {
	t.Run("functions reject nil mediator", func(t *testing.T) {
		// Given: a nil Mediator interface.

		// When: both package functions receive it.
		_, errSend := Send[pingRequest, string](context.Background(), nil, pingRequest{})
		errPublish := Publish[orderNotification](context.Background(), nil, orderNotification{})

		// Then: both name the exact nil kind.
		mustContains(t, errSend.Error(), "nil sender")
		mustContains(t, errPublish.Error(), "nil publisher")
	})
}

func TestWithMiddleware(t *testing.T) {
	t.Run("wraps every handler call, first registered is outermost", func(t *testing.T) {
		// Given: two middleware and two subscribers; the trace records the order.
		var trace []string

		mtr, err := New(
			WithMiddleware(
				func(ctx context.Context, n any, next Next) error {
					trace = append(trace, "outer-before:"+fmt.Sprintf("%T", n))

					err := next(ctx)

					trace = append(trace, "outer-after")

					return err
				}),
			WithMiddleware(
				func(ctx context.Context, _ any, next Next) error {
					trace = append(trace, "inner-before")
					defer func() { trace = append(trace, "inner-after") }()

					return next(ctx)
				}),
			WithNotificationHandler(&stubNotificationHandler{name: "first", log: &trace}),
			WithNotificationHandler(&stubNotificationHandler{name: "second", log: &trace}),
		)
		mustNoError(t, err)

		// When
		err = Publish(context.Background(), mtr, orderNotification{OrderID: 7})

		// Then: a pipeline around every subscriber; the first middleware is the outermost.
		mustNoError(t, err)
		mustEqual(t, []string{
			"outer-before:mediatr.orderNotification",
			"inner-before", "first", "inner-after", "outer-after",
			"outer-before:mediatr.orderNotification",
			"inner-before", "second", "inner-after", "outer-after",
		}, trace)
	})

	t.Run("applies to runtime-typed events", func(t *testing.T) {
		// Given
		var seen []string

		mtr, err := New(
			WithMiddleware(
				func(ctx context.Context, n any, next Next) error {
					seen = append(seen, fmt.Sprintf("%T", n))

					return next(ctx)
				}),
			WithNotificationHandler(&stubNotificationHandler{}),
		)
		mustNoError(t, err)

		// When: the event is published through the method directly, as any.
		var event any = orderNotification{OrderID: 3}

		err = mtr.Publish(context.Background(), event)

		// Then
		mustNoError(t, err)
		mustEqual(t, []string{"mediatr.orderNotification"}, seen)
	})

	t.Run("skips handler when middleware short-circuits", func(t *testing.T) {
		// Given: the middleware does not call next.
		handler := &stubNotificationHandler{}

		mtr, err := New(
			WithNotificationHandler(handler),
			WithMiddleware(
				func(context.Context, any, Next) error { return nil }),
		)
		mustNoError(t, err)

		// When
		err = Publish(context.Background(), mtr, orderNotification{OrderID: 7})

		// Then: the handler is skipped, there is no error.
		mustNoError(t, err)
		mustEmpty(t, handler.calls)
	})

	t.Run("returns middleware error and stops delivery by default", func(t *testing.T) {
		// Given: fail-fast: a middleware error stops the publishing.
		errBoom := errors.New("boom")

		first := &stubNotificationHandler{}
		second := &stubNotificationHandler{}

		mtr, err := New(
			WithNotificationHandler(first),
			WithNotificationHandler(second),
			WithMiddleware(
				func(context.Context, any, Next) error { return errBoom }),
		)
		mustNoError(t, err)

		// When
		err = Publish(context.Background(), mtr, orderNotification{OrderID: 7})

		// Then
		mustErrorIs(t, err, errBoom)
		mustEmpty(t, first.calls)
		mustEmpty(t, second.calls)
	})
}

// recordingSender returns a Send wrapper recording the call order into a log.
func recordingSender(name string, log *[]string) func(Sender) Sender {
	return func(next Sender) Sender {
		return senderRecorder{name: name, log: log, next: next}
	}
}

// senderFunc adapts a function to the Sender interface.
type senderFunc func(ctx context.Context, request any) (any, error)

func (f senderFunc) Send(ctx context.Context, request any) (any, error) {
	return f(ctx, request)
}

// senderRecorder records its Send pass and forwards to the next sender.
type senderRecorder struct {
	name string
	log  *[]string
	next Sender
}

func (r senderRecorder) Send(ctx context.Context, request any) (any, error) {
	*r.log = append(*r.log, r.name+":send")

	return r.next.Send(ctx, request)
}

// recordingPublisher returns a Publish wrapper recording the call order into a log.
func recordingPublisher(name string, log *[]string) func(Publisher) Publisher {
	return func(next Publisher) Publisher {
		return publisherRecorder{name: name, log: log, next: next}
	}
}

// publisherRecorder records its Publish pass and forwards to the next publisher.
type publisherRecorder struct {
	name string
	log  *[]string
	next Publisher
}

func (r publisherRecorder) Publish(ctx context.Context, notifications ...any) error {
	*r.log = append(*r.log, r.name+":publish")

	return r.next.Publish(ctx, notifications...)
}

func TestWithOptions(t *testing.T) {
	t.Run("applies grouped options in order", func(t *testing.T) {
		// Given: a group of middleware and a subscriber applied as one option.
		var log []string

		mtr, err := New(
			WithOptions(
				WithMiddleware(func(ctx context.Context, _ any, next Next) error {
					log = append(log, "middleware:before")

					err := next(ctx)

					log = append(log, "middleware:after")

					return err
				}),
				WithNotificationHandler(&stubNotificationHandler{}),
			),
		)
		mustNoError(t, err)

		// When
		err = Publish(context.Background(), mtr, orderNotification{})

		// Then: the group applied its options: the middleware wrapped the subscriber.
		mustNoError(t, err)
		mustEqual(t, []string{"middleware:before", "middleware:after"}, log)
	})

	t.Run("propagates first sub-option error with its call site", func(t *testing.T) {
		// Given: a failing option inside the group.
		group := WithOptions(
			WithRequestHandler[pingRequest, string](nil),
		)

		// When
		_, err := New(group)

		// Then: the error surfaces with the creation site of the failing option, not of the group.
		mustErrorIs(t, err, errNilHandler)
		mustContains(t, err.Error(), "WithRequestHandler created at")
	})

	t.Run("empty group is a no-op", func(t *testing.T) {
		// Given: an option group without sub-options.
		group := WithOptions()

		// When
		mtr, err := New(group)

		// Then: the empty group assembles a mediator without a single registration.
		mustNoError(t, err)
		_, err = Send[pingRequest, string](context.Background(), mtr, pingRequest{})
		mustContains(t, err.Error(), "handler not registered")
	})
}

func TestWithSendDecorator(t *testing.T) {
	t.Run("wraps the whole dispatch, first registered is outermost", func(t *testing.T) {
		// Given: two wrappers over one mediator with a handler.
		var log []string

		mtr, err := New(
			WithSendDecorator(recordingSender("first", &log)),
			WithSendDecorator(recordingSender("second", &log)),
			WithRequestHandler[pingRequest, string](&stubPingHandler{res: "pong"}),
		)
		mustNoError(t, err)

		// When
		res, err := Send[pingRequest, string](context.Background(), mtr, pingRequest{})

		// Then: the first registered one is the outermost; the handler received the request.
		mustNoError(t, err)
		mustEqual(t, "pong", res)
		mustEqual(t, []string{"first:send", "second:send"}, log)
	})

	t.Run("wraps the no-handler path", func(t *testing.T) {
		// Given: a send wrapper around a mediator without a handler for the type.
		var log []string

		mtr, err := New(
			WithSendDecorator(recordingSender("outer", &log)),
			WithRequestHandler[pingRequest, string](&stubPingHandler{res: "pong"}),
		)
		mustNoError(t, err)

		// When: a request with no registered handler.
		_, err = Send[orderNotification, any](context.Background(), mtr, orderNotification{})

		// Then: the wrapper saw the lookup miss and its not-registered error.
		mustContains(t, err.Error(), "handler not registered")
		mustEqual(t, []string{"outer:send"}, log)
	})

	t.Run("rejects nil decorator", func(t *testing.T) {
		// Given: a nil value passed instead of a wrapper function.
		decorator := WithSendDecorator(nil)

		// When
		_, err := New(decorator)

		// Then
		mustErrorIs(t, err, errNilDecorator)
		mustContains(t, err.Error(), "WithSendDecorator created at")
	})

	t.Run("fails when decorator returns nil", func(t *testing.T) {
		// Given: a wrapper that forgot to return a sender.
		decorator := WithSendDecorator(func(Sender) Sender { return nil })

		// When
		_, err := New(decorator)

		// Then
		mustContains(t, err.Error(), "send decorator returned nil Sender")
	})
}

func TestWithPublishDecorator(t *testing.T) {
	t.Run("wraps the whole publication, first registered is outermost", func(t *testing.T) {
		// Given
		var log []string

		created := &stubNotificationHandler{}

		mtr, err := New(
			WithPublishDecorator(recordingPublisher("first", &log)),
			WithPublishDecorator(recordingPublisher("second", &log)),
			WithNotificationHandler(created),
		)
		mustNoError(t, err)

		// When
		err = Publish(context.Background(), mtr, orderNotification{OrderID: 7})

		// Then
		mustNoError(t, err)
		mustEqual(t, []string{"first:publish", "second:publish"}, log)
		mustLen(t, created.calls, 1)
	})

	t.Run("wraps once per call, not once per subscriber", func(t *testing.T) {
		// Given: one wrapper and two subscribers of the same type.
		var log []string

		first := &stubNotificationHandler{name: "first"}
		second := &stubNotificationHandler{name: "second"}

		mtr, err := New(
			WithPublishDecorator(recordingPublisher("outer", &log)),
			WithNotificationHandler(first),
			WithNotificationHandler(second),
		)
		mustNoError(t, err)

		// When: one call with two notifications.
		err = Publish(
			context.Background(),
			mtr,
			orderNotification{OrderID: 1},
			orderNotification{OrderID: 2},
		)

		// Then: the wrapper ran once for the whole publication; the subscribers
		// received every notification.
		mustNoError(t, err)
		mustEqual(t, []string{"outer:publish"}, log)
		mustLen(t, first.calls, 2)
		mustLen(t, second.calls, 2)
	})

	t.Run("rejects nil decorator", func(t *testing.T) {
		// Given: a nil value passed instead of a wrapper function.
		decorator := WithPublishDecorator(nil)

		// When
		_, err := New(decorator)

		// Then
		mustErrorIs(t, err, errNilDecorator)
		mustContains(t, err.Error(), "WithPublishDecorator created at")
	})

	t.Run("fails when decorator returns nil", func(t *testing.T) {
		// Given: a wrapper that forgot to return a publisher.
		decorator := WithPublishDecorator(func(Publisher) Publisher { return nil })

		// When
		_, err := New(decorator)

		// Then
		mustContains(t, err.Error(), "publish decorator returned nil Publisher")
	})
}

// countingSender counts the requests that passed through the decorated dispatch.
type countingSender struct {
	next  Sender
	sends *atomic.Int64
}

func (d countingSender) Send(ctx context.Context, request any) (any, error) {
	d.sends.Add(1)

	return d.next.Send(ctx, request)
}

func TestNewProxy(t *testing.T) {
	t.Run("leaves the proxy unassembled: the dispatch waits", func(t *testing.T) {
		// Given: a fresh proxy and a live ctx.
		prx := NewProxy()
		ctx, cancel := context.WithCancel(context.Background())

		done := make(chan error)

		// When: the dispatch starts on the fresh proxy.
		go func() {
			_, err := Send[pingRequest, string](ctx, prx, pingRequest{})
			done <- err
		}()

		// Then: it is still waiting: nothing has settled the proxy.
		select {
		case <-prx.ready:
			t.Fatal("the assembly settled without Assemble")
		case <-prx.fail:
			t.Fatal("the assembly failed without Assemble")
		case err := <-done:
			t.Fatalf("the dispatch settled without Assemble: %v", err)
		default:
		}

		// And: the cancel unblocks the wait with the ctx error.
		cancel()
		mustErrorIs(t, <-done, context.Canceled)
	})
}

func TestProxy_Assemble(t *testing.T) {
	t.Run("publishes the decorated chain to every holder", func(t *testing.T) {
		// Given: a counting decorator installed at Assemble.
		prx := NewProxy()

		var sends atomic.Int64

		mtr, err := prx.Assemble(
			WithSendDecorator(func(next Sender) Sender {
				return countingSender{next: next, sends: &sends}
			}),
			WithRequestFunc(
				func(context.Context, pingRequest) (string, error) { return "pong", nil }),
		)
		mustNoError(t, err)

		// When: one dispatch through the proxy, one through the direct handle.
		_, err = Send[pingRequest, string](context.Background(), prx, pingRequest{})
		mustNoError(t, err)
		_, err = Send[pingRequest, string](context.Background(), mtr, pingRequest{})
		mustNoError(t, err)

		// Then: the early holder passes through the send decorator too.
		mustEqual(t, int64(2), sends.Load())
	})

	t.Run("rejects the second call after the first assembly", func(t *testing.T) {
		// Given: a proxy assembled once.
		prx := NewProxy()
		_, err := prx.Assemble(WithRequestFunc(
			func(context.Context, pingRequest) (string, error) { return "first", nil }))
		mustNoError(t, err)

		// When: the second call.
		_, err = prx.Assemble(WithRequestFunc(
			func(context.Context, pingRequest) (string, error) { return "second", nil }))

		// Then: the sentinel with the place of the call, the first assembly alive.
		mustContains(t, err.Error(), "already assembled")
		mustContains(t, err.Error(), "Assemble created at")
		answer, err := Send[pingRequest, string](context.Background(), prx, pingRequest{})
		mustNoError(t, err)
		mustEqual(t, "first", answer)
	})

	t.Run("keeps the first assembly serving when the second call is broken", func(t *testing.T) {
		// Given: a live assembly with the "first" handler.
		prx := NewProxy()
		_, err := prx.Assemble(WithRequestFunc(
			func(context.Context, pingRequest) (string, error) { return "first", nil }))
		mustNoError(t, err)

		// When: a broken second call is rejected by the single-shot guard.
		_, err = prx.Assemble(WithRequestFunc[pingRequest, string](nil))
		mustContains(t, err.Error(), "already assembled")

		// Then: the first assembly keeps serving.
		answer, err := Send[pingRequest, string](context.Background(), prx, pingRequest{})
		mustNoError(t, err)
		mustEqual(t, "first", answer)
	})

	t.Run("consumes the single attempt on a failure", func(t *testing.T) {
		// Given: a broken first call: a nil handler.
		prx := NewProxy()
		_, err := prx.Assemble(WithRequestFunc[pingRequest, string](nil))
		mustContains(t, err.Error(), "WithRequestFunc created at")

		// When: any retry.
		_, err = prx.Assemble(WithRequestFunc(
			func(context.Context, pingRequest) (string, error) { return "pong", nil }))

		// Then: the attempt is consumed, the dispatch settles with the failure.
		mustContains(t, err.Error(), "already assembled")
		_, err = Send[pingRequest, string](context.Background(), prx, pingRequest{})
		mustContains(t, err.Error(), "assembly failed")
	})

	t.Run("rejects the concurrent second call", func(t *testing.T) {
		// Given: eight goroutines assembling one proxy at once.
		prx := NewProxy()

		const workers = 8

		var (
			wg         sync.WaitGroup
			successes  atomic.Int64
			rejections atomic.Int64
		)

		// When: every worker races for the single assembly slot.
		for range workers {
			wg.Add(1)

			go func() {
				defer wg.Done()

				_, err := prx.Assemble(WithRequestFunc(
					func(context.Context, pingRequest) (string, error) { return "pong", nil }))
				switch {
				case err == nil:
					successes.Add(1)
				case strings.Contains(err.Error(), "already assembled"):
					rejections.Add(1)
				default:
					t.Error(err)
				}
			}()
		}

		wg.Wait()

		// Then: exactly one assembly won, the rest carry the sentinel.
		mustEqual(t, int64(1), successes.Load())
		mustEqual(t, int64(workers-1), rejections.Load())
	})

	t.Run("reports the nil proxy error on a nil receiver", func(t *testing.T) {
		// Given: a nil *Proxy.
		var prx *Proxy

		// When: Assemble is called on the nil receiver.
		_, err := prx.Assemble(WithRequestFunc(
			func(context.Context, pingRequest) (string, error) { return "pong", nil }))

		// Then: the error instead of a panic.
		mustContains(t, err.Error(), "nil proxy")
	})
}

func TestProxy_Send(t *testing.T) {
	t.Run("waits for the first Assemble", func(t *testing.T) {
		// Given: a proxy with no assembly yet and a dispatch in flight.
		prx := NewProxy()

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		type result struct {
			answer string
			err    error
		}

		done := make(chan result, 2)
		started := make(chan struct{})

		// The dispatch goroutine signals its start, then parks in the wait.
		go func() {
			close(started)

			answer, err := Send[pingRequest, string](ctx, prx, pingRequest{})
			done <- result{answer: answer, err: err}
		}()

		// The assembly waits for the signal, so it never lands before the
		// dispatch goroutine is running.
		go func() {
			<-started

			_, err := prx.Assemble(WithRequestFunc(
				func(context.Context, pingRequest) (string, error) { return "pong", nil }))
			mustNoError(t, err)
		}()

		// When: the assembly lands while the dispatch is waiting.
		got := <-done

		// Then: the waiting dispatch proceeds with the fresh assembly.
		mustNoError(t, got.err)
		mustEqual(t, "pong", got.answer)
	})

	t.Run("reports the context error of a cancelled wait", func(t *testing.T) {
		// Given: a proxy that is never assembled and an already cancelled ctx.
		prx := NewProxy()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		// When
		_, err := Send[pingRequest, string](ctx, prx, pingRequest{})

		// Then: the wait returns the context error immediately.
		mustErrorIs(t, err, context.Canceled)
	})

	t.Run("settles with the assembly failure after a failed assembly", func(t *testing.T) {
		// Given: a broken assembly: the attempt is consumed for good.
		prx := NewProxy()
		_, err := prx.Assemble(WithRequestFunc[pingRequest, string](nil))
		mustError(t, err)

		// When: the ctx is live, but the wiring already broke.
		_, err = Send[pingRequest, string](context.Background(), prx, pingRequest{})

		// Then: the wait settles immediately with the sentinel wrapping the cause.
		mustContains(t, err.Error(), "assembly failed")
		mustErrorIs(t, err, errNilHandler)
		mustContains(t, err.Error(), "WithRequestFunc created at")
	})

	t.Run("skips the wait on an assembled proxy", func(t *testing.T) {
		// Given: an assembled proxy.
		prx := NewProxy()
		_, err := prx.Assemble(WithRequestFunc(
			func(context.Context, pingRequest) (string, error) { return "pong", nil }))
		mustNoError(t, err)

		// When: the ready channel is closed, so the wait is a plain load.
		answer, err := Send[pingRequest, string](context.Background(), prx, pingRequest{})

		// Then
		mustNoError(t, err)
		mustEqual(t, "pong", answer)
	})

	t.Run("reports the nil proxy error on a nil receiver", func(t *testing.T) {
		// Given: a nil *Proxy flowing where a Mediator is expected.
		var prx *Proxy

		// When
		_, err := Send[pingRequest, string](context.Background(), prx, pingRequest{})

		// Then: the error instead of a panic.
		mustContains(t, err.Error(), "nil proxy")
	})
}

func TestProxy_Publish(t *testing.T) {
	t.Run("waits for the first Assemble", func(t *testing.T) {
		// Given: a proxy with no assembly yet and a publish in flight.
		prx := NewProxy()

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		done := make(chan error, 2)
		started := make(chan struct{})

		// The dispatch goroutine signals its start, then parks in the wait.
		go func() {
			close(started)

			done <- Publish(ctx, prx, orderNotification{})
		}()

		// The assembly waits for the signal, so it never lands before the
		// dispatch goroutine is running.
		go func() {
			<-started

			_, err := prx.Assemble(WithNotificationFunc(
				func(context.Context, orderNotification) error { return nil }))
			mustNoError(t, err)
		}()

		// When: the publication waits for the assembly to land.
		gotErr := <-done

		// Then: the dispatch proceeds with the fresh assembly.
		mustNoError(t, gotErr)
	})

	t.Run("reports the context error of a cancelled wait", func(t *testing.T) {
		// Given: a proxy that is never assembled and an already cancelled ctx.
		prx := NewProxy()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		// When
		err := Publish(ctx, prx, orderNotification{})

		// Then: the wait returns the context error immediately.
		mustErrorIs(t, err, context.Canceled)
	})

	t.Run("settles with the assembly failure after a failed assembly", func(t *testing.T) {
		// Given: a broken assembly: the attempt is consumed for good.
		prx := NewProxy()
		_, err := prx.Assemble(WithRequestFunc[pingRequest, string](nil))
		mustError(t, err)

		// When: the ctx is live, but the wiring already broke.
		err = Publish(context.Background(), prx, orderNotification{})

		// Then: the wait settles immediately with the sentinel wrapping the
		// cause: both errors are discoverable through errors.Is, and the
		// option error carries the creation site.
		mustContains(t, err.Error(), "assembly failed")
		mustErrorIs(t, err, errNilHandler)
		mustContains(t, err.Error(), "WithRequestFunc created at")
	})

	t.Run("reports the nil proxy error on a nil receiver", func(t *testing.T) {
		// Given: a nil *Proxy flowing where a Mediator is expected.
		var prx *Proxy

		// When
		err := Publish(context.Background(), prx, orderNotification{})

		// Then: the error instead of a panic.
		mustContains(t, err.Error(), "nil proxy")
	})
}

func TestProxyConcurrentDispatch(t *testing.T) {
	t.Run("the dispatch under the first Assemble proceeds once it lands", func(t *testing.T) {
		// Given: four goroutines dispatching while the first assembly lands.
		prx := NewProxy()

		var wg sync.WaitGroup

		for range 4 {
			wg.Add(1)

			go func() {
				defer wg.Done()

				for range 50 {
					// The dispatches wait for the assembly instead of failing.
					if _, err := Send[pingRequest, string](
						context.Background(),
						prx,
						pingRequest{},
					); err != nil {
						t.Error(err)
					}

					if err := Publish(context.Background(), prx, orderNotification{}); err != nil {
						t.Error(err)
					}
				}
			}()
		}

		// When: the single assembly lands under the load.
		_, err := prx.Assemble(
			WithRequestFunc(
				func(context.Context, pingRequest) (string, error) { return "pong", nil }),
			WithNotificationFunc(
				func(context.Context, orderNotification) error { return nil }),
		)
		mustNoError(t, err)

		wg.Wait()

		// Then: the dispatches saw the assembly.
		answer, err := Send[pingRequest, string](context.Background(), prx, pingRequest{})
		mustNoError(t, err)
		mustEqual(t, "pong", answer)
	})
}

func TestWithError(t *testing.T) {
	t.Run("a nil error is a no-op", func(t *testing.T) {
		// Given: an error option carrying nothing.

		// When
		mtr, err := New(
			WithError(nil),
			WithRequestFunc(
				func(context.Context, pingRequest) (string, error) { return "pong", nil }),
		)

		// Then: the assembly succeeds; the paired option applied.
		mustNoError(t, err)

		answer, err := Send[pingRequest, string](context.Background(), mtr, pingRequest{})
		mustNoError(t, err)
		mustEqual(t, "pong", answer)
	})

	t.Run("fails the assembly with the carried error", func(t *testing.T) {
		// Given: an option carrying nothing but an error.
		errBoom := errors.New("boom")

		// When
		_, err := New(
			WithError(errBoom),
			WithRequestFunc(
				func(context.Context, pingRequest) (string, error) { return "pong", nil }),
		)

		// Then: the assembly fails with the place the option was created at;
		// the paired option never applied.
		mustErrorIs(t, err, errBoom)
		mustContains(t, err.Error(), "WithError created at")
	})
}

func TestWithOrError(t *testing.T) {
	t.Run("passes the option through when err is nil", func(t *testing.T) {
		// Given: a single option as a one-element group, paired with a nil error.
		option := WithRequestFunc(
			func(context.Context, pingRequest) (string, error) { return "pong", nil })

		// When
		mtr, err := New(WithOrError([]Option{option}, nil))

		// Then: the option applied as-is.
		mustNoError(t, err)

		answer, err := Send[pingRequest, string](context.Background(), mtr, pingRequest{})
		mustNoError(t, err)
		mustEqual(t, "pong", answer)
	})

	t.Run("fails the assembly when err is not nil", func(t *testing.T) {
		// Given: an option paired with a non-nil error.
		option := WithRequestFunc(
			func(context.Context, pingRequest) (string, error) { return "pong", nil })
		errBoom := errors.New("boom")

		// When
		mtr, err := New(WithOrError([]Option{option}, errBoom))

		// Then: the assembly fails with the place WithOrError was called at;
		// the option never applied.
		mustErrorIs(t, err, errBoom)
		mustContains(t, err.Error(), "WithOrError created at")
		mustNil(t, mtr)
	})

	t.Run("applies a group of options", func(t *testing.T) {
		// Given: two options as one slice paired with a nil error.
		options := []Option{
			WithRequestFunc(
				func(context.Context, pingRequest) (string, error) { return "pong", nil }),
			WithNotificationFunc(
				func(context.Context, orderNotification) error { return nil }),
		}

		// When
		mtr, err := New(WithOrError(options, nil))

		// Then: every option of the group applied.
		mustNoError(t, err)

		answer, err := Send[pingRequest, string](context.Background(), mtr, pingRequest{})
		mustNoError(t, err)
		mustEqual(t, "pong", answer)
		mustNoError(t, Publish(context.Background(), mtr, orderNotification{}))
	})

	t.Run("registers a middleware", func(t *testing.T) {
		// Given: a middleware paired with a nil error.
		var calls int

		mw := func(ctx context.Context, notification any, next Next) error {
			calls++

			return next(ctx)
		}

		// When
		mtr, err := New(
			WithOrError(mw, nil),
			WithNotificationFunc(
				func(context.Context, orderNotification) error { return nil }),
		)

		// Then: the middleware wraps the delivery.
		mustNoError(t, err)
		mustNoError(t, Publish(context.Background(), mtr, orderNotification{}))
		mustEqual(t, 1, calls)
	})

	t.Run("registers a send decorator", func(t *testing.T) {
		// Given: a send decorator paired with a nil error.
		var calls int

		dec := func(next Sender) Sender {
			return senderFunc(func(ctx context.Context, request any) (any, error) {
				calls++

				return next.Send(ctx, request)
			})
		}

		// When
		mtr, err := New(
			WithOrError(dec, nil),
			WithRequestFunc(
				func(context.Context, pingRequest) (string, error) { return "pong", nil }),
		)

		// Then: the decorator wraps the dispatch.
		mustNoError(t, err)

		_, err = Send[pingRequest, string](context.Background(), mtr, pingRequest{})
		mustNoError(t, err)
		mustEqual(t, 1, calls)
	})

	t.Run("passes a fallible constructor through", func(t *testing.T) {
		// Given
		wantErr := errors.New("boom")
		newLogging := func() (Middleware, error) {
			return nil, wantErr
		}

		// When
		_, gotErr := New(WithOrError(newLogging()))

		// Then
		mustError(t, gotErr)
		mustErrorIs(t, gotErr, wantErr)
	})

	t.Run("registers a publish decorator", func(t *testing.T) {
		// Given: a publish decorator paired with a nil error.
		var calls int

		dec := func(next Publisher) Publisher {
			return publisherFunc(func(ctx context.Context, notifications ...any) error {
				calls++

				return next.Publish(ctx, notifications...)
			})
		}

		// When
		mtr, err := New(
			WithOrError(dec, nil),
			WithNotificationFunc(
				func(context.Context, orderNotification) error { return nil }),
		)

		// Then: the decorator wraps the publication.
		mustNoError(t, err)
		mustNoError(t, Publish(context.Background(), mtr, orderNotification{}))
		mustEqual(t, 1, calls)
	})

	t.Run("registers a middleware", func(t *testing.T) {
		// Given: a middleware defined as the named type.
		var calls int

		mw := Middleware(func(ctx context.Context, _ any, next Next) error {
			calls++

			return next(ctx)
		})

		// When
		mtr, err := New(
			WithOrError(mw, nil),
			WithNotificationFunc(
				func(context.Context, orderNotification) error { return nil }),
		)

		// Then: the middleware wraps the notification delivery.
		mustNoError(t, err)
		mustNoError(t, Publish(context.Background(), mtr, orderNotification{}))
		mustEqual(t, 1, calls)
	})
}

// publisherFunc adapts a function to the Publisher interface.
type publisherFunc func(ctx context.Context, notifications ...any) error

func (f publisherFunc) Publish(ctx context.Context, notifications ...any) error {
	return f(ctx, notifications...)
}

func TestWithRequestHandlerOrError(t *testing.T) {
	t.Run("registers the handler when err is nil", func(t *testing.T) {
		// Given: a handler function paired with a nil error.
		fn := RequestHandlerFunc[pingRequest, string](
			func(context.Context, pingRequest) (string, error) { return "pong", nil })

		// When
		mtr, err := New(WithRequestHandlerOrError(fn, nil))

		// Then: the Func form registered: it implements RequestHandler.
		mustNoError(t, err)

		answer, err := Send[pingRequest, string](context.Background(), mtr, pingRequest{})
		mustNoError(t, err)
		mustEqual(t, "pong", answer)
	})

	t.Run("fails the assembly when err is not nil", func(t *testing.T) {
		// Given: a handler paired with a non-nil error.
		handler := &stubPingHandler{res: "pong"}
		errBoom := errors.New("boom")

		// When
		mtr, err := New(WithRequestHandlerOrError[pingRequest, string](handler, errBoom))

		// Then: the assembly fails with the place the option was created at.
		mustErrorIs(t, err, errBoom)
		mustContains(t, err.Error(), "WithRequestHandlerOrError created at")
		mustNil(t, mtr)
	})

	t.Run("passes a fallible constructor through", func(t *testing.T) {
		// Given
		wantErr := errors.New("boom")
		newHandlePing := func() (RequestHandler[pingRequest, string], error) {
			return nil, wantErr
		}

		// When
		_, gotErr := New(WithRequestHandlerOrError(newHandlePing()))

		// Then
		mustError(t, gotErr)
		mustErrorIs(t, gotErr, wantErr)
	})
}

func TestWithNotificationHandlerOrError(t *testing.T) {
	t.Run("registers the handler when err is nil", func(t *testing.T) {
		// Given: a handler function paired with a nil error.
		fn := NotificationHandlerFunc[orderNotification](
			func(context.Context, orderNotification) error { return nil })

		// When
		mtr, err := New(WithNotificationHandlerOrError(fn, nil))

		// Then: the Func form registered.
		mustNoError(t, err)
		mustNoError(t, Publish(context.Background(), mtr, orderNotification{}))
	})

	t.Run("fails the assembly when err is not nil", func(t *testing.T) {
		// Given: a handler paired with a non-nil error.
		handler := &stubNotificationHandler{}
		errBoom := errors.New("boom")

		// When
		mtr, err := New(WithNotificationHandlerOrError[orderNotification](handler, errBoom))

		// Then: the assembly fails with the place the option was created at.
		mustErrorIs(t, err, errBoom)
		mustContains(t, err.Error(), "WithNotificationHandlerOrError created at")
		mustNil(t, mtr)
	})

	t.Run("passes a fallible constructor through", func(t *testing.T) {
		// Given
		wantErr := errors.New("boom")
		newHandleOrder := func() (NotificationHandler[orderNotification], error) {
			return nil, wantErr
		}

		// When
		_, gotErr := New(WithNotificationHandlerOrError(newHandleOrder()))

		// Then
		mustError(t, gotErr)
		mustErrorIs(t, gotErr, wantErr)
	})
}

func TestWithRequestFuncOrError(t *testing.T) {
	t.Run("registers the function when err is nil", func(t *testing.T) {
		// Given: a handler function paired with a nil error.
		fn := func(context.Context, pingRequest) (string, error) { return "pong", nil }

		// When: both type parameters are inferred from the signature.
		mtr, err := New(WithRequestFuncOrError(fn, nil))

		// Then
		mustNoError(t, err)

		answer, err := Send[pingRequest, string](context.Background(), mtr, pingRequest{})
		mustNoError(t, err)
		mustEqual(t, "pong", answer)
	})

	t.Run("fails the assembly when err is not nil", func(t *testing.T) {
		// Given: a handler function paired with a non-nil error.
		errBoom := errors.New("boom")

		// When
		mtr, err := New(WithRequestFuncOrError(
			func(context.Context, pingRequest) (string, error) { return "pong", nil },
			errBoom))

		// Then: the assembly fails with the place the option was created at.
		mustErrorIs(t, err, errBoom)
		mustContains(t, err.Error(), "WithRequestFuncOrError created at")
		mustNil(t, mtr)
	})

	t.Run("passes a fallible constructor through", func(t *testing.T) {
		// Given
		wantErr := errors.New("boom")
		newHandlePing := func() (func(context.Context, pingRequest) (string, error), error) {
			return nil, wantErr
		}

		// When
		_, gotErr := New(WithRequestFuncOrError(newHandlePing()))

		// Then
		mustError(t, gotErr)
		mustErrorIs(t, gotErr, wantErr)
	})
}

func TestWithNotificationFuncOrError(t *testing.T) {
	t.Run("registers the function when err is nil", func(t *testing.T) {
		// Given: a handler function paired with a nil error.
		fn := func(context.Context, orderNotification) error { return nil }

		// When: the type parameter is inferred from the signature.
		mtr, err := New(WithNotificationFuncOrError(fn, nil))

		// Then
		mustNoError(t, err)
		mustNoError(t, Publish(context.Background(), mtr, orderNotification{}))
	})

	t.Run("fails the assembly when err is not nil", func(t *testing.T) {
		// Given: a handler function paired with a non-nil error.
		errBoom := errors.New("boom")

		// When
		mtr, err := New(WithNotificationFuncOrError(
			func(context.Context, orderNotification) error { return nil },
			errBoom))

		// Then: the assembly fails with the place the option was created at.
		mustErrorIs(t, err, errBoom)
		mustContains(t, err.Error(), "WithNotificationFuncOrError created at")
		mustNil(t, mtr)
	})

	t.Run("passes a fallible constructor through", func(t *testing.T) {
		// Given
		wantErr := errors.New("boom")
		newHandleOrder := func() (func(context.Context, orderNotification) error, error) {
			return nil, wantErr
		}

		// When
		_, gotErr := New(WithNotificationFuncOrError(newHandleOrder()))

		// Then
		mustError(t, gotErr)
		mustErrorIs(t, gotErr, wantErr)
	})
}
