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
	"sync"
	"testing"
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

// tracingInterceptor is an interceptor stub: it writes before/after marks into a shared log.
func tracingInterceptor(name string, log *[]string) Interceptor {
	return func(ctx context.Context, request any, handler Handler) (any, error) {
		*log = append(*log, name+":before")

		res, err := handler(ctx, request)

		*log = append(*log, name+":after")

		return res, err
	}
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

func TestMediator_Send(t *testing.T) {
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
		// Given — the handler is registered with a string response.
		handler := &stubPingHandler{res: "pong!"}
		mtr := newMediatorWith[pingRequest, string](t, handler)

		// When — the caller states a different response type.
		res, err := Send[pingRequest, int](context.Background(), mtr, pingRequest{Suffix: "!"})

		// Then — the handler has already run: the mismatch is caught at the result assertion.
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

	t.Run("wraps interceptors in registration order", func(t *testing.T) {
		// Given
		var log []string

		mtr, err := New(
			WithRequestHandler[pingRequest, string](&stubPingHandler{res: "pong"}),
			WithInterceptor(tracingInterceptor("outer", &log)),
			WithInterceptor(tracingInterceptor("inner", &log)),
		)
		mustNoError(t, err)

		// When
		res, err := Send[pingRequest, string](context.Background(), mtr, pingRequest{})

		// Then
		mustNoError(t, err)
		mustEqual(t, "pong", res)
		mustEqual(t, []string{
			"outer:before",
			"inner:before",
			"inner:after",
			"outer:after",
		}, log)
	})

	t.Run("skips handler when interceptor short-circuits", func(t *testing.T) {
		// Given
		handler := &stubPingHandler{res: "pong"}

		errValidation := errors.New("validation failed")

		mtr, err := New(
			WithRequestHandler[pingRequest, string](handler),
			WithInterceptor(
				func(context.Context, any, Handler) (any, error) {
					return nil, errValidation
				}),
		)
		mustNoError(t, err)

		// When
		_, err = Send[pingRequest, string](context.Background(), mtr, pingRequest{})

		// Then
		mustErrorIs(t, err, errValidation)
		mustEmpty(t, handler.calls)
	})

	t.Run("propagates request to interceptors", func(t *testing.T) {
		// Given
		var seen pingRequest

		mtr, err := New(
			WithRequestHandler[pingRequest, string](&stubPingHandler{res: "pong"}),
			WithInterceptor(
				func(_ context.Context, request any, handler Handler) (any, error) {
					seen = request.(pingRequest)

					return handler(context.Background(), request)
				}),
		)
		mustNoError(t, err)

		// When
		_, err = Send[pingRequest, string](context.Background(), mtr, pingRequest{Suffix: "?"})

		// Then
		mustNoError(t, err)
		mustEqual(t, pingRequest{Suffix: "?"}, seen)
	})

	t.Run("interceptor can replace request with a copy", func(t *testing.T) {
		// Given — the interceptor modifies the request: the handler receives a copy.
		handler := &stubPingHandler{res: "pong"}

		mtr, err := New(
			WithRequestHandler[pingRequest, string](handler),
			WithInterceptor(
				func(ctx context.Context, request any, handler Handler) (any, error) {
					req := request.(pingRequest)
					req.Suffix = req.Suffix + "!"

					return handler(ctx, req)
				}),
		)
		mustNoError(t, err)

		// When
		res, err := Send[pingRequest, string](context.Background(), mtr, pingRequest{Suffix: "?"})

		// Then — the handler received the modified copy, the response traveled through.
		mustNoError(t, err)
		mustEqual(t, "pong", res)
		mustEqual(t, []pingRequest{{Suffix: "?!"}}, handler.calls)
	})

	t.Run("fails when interceptor passes wrong request type", func(t *testing.T) {
		// Given — the interceptor passed a request of a different type to handler.
		mtr, err := New(
			WithRequestHandler[pingRequest, string](&stubPingHandler{res: "pong"}),
			WithInterceptor(
				func(ctx context.Context, _ any, handler Handler) (any, error) {
					return handler(ctx, "not a pingRequest")
				}),
		)
		mustNoError(t, err)

		// When
		_, err = Send[pingRequest, string](context.Background(), mtr, pingRequest{})

		// Then
		mustError(t, err)
		mustContains(t, err.Error(), "unexpected request type")
	})

	t.Run("fails when handler is not registered", func(t *testing.T) {
		// Given
		mtr, err := New()
		mustNoError(t, err)

		// When
		_, err = Send[pingRequest, string](context.Background(), mtr, pingRequest{})

		// Then
		mustErrorIs(t, err, ErrHandlerNotFound)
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
			WithInterceptor(
				func(ctx context.Context, request any, handler Handler) (any, error) {
					return handler(ctx, request)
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
		// Given — the recommended way to declare a request without a result:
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
		// Given — the fail-fast strategy: the handler after the failing one does not run.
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

		// Then — the error of the first failing handler is returned.
		mustErrorIs(t, err, errA)
		mustNotErrorIs(t, err, errB)
		mustEqual(t, []string{"ok", "a"}, log)
	})

	t.Run("is a no-op without handlers", func(t *testing.T) {
		// Given — a notification does not have to have subscribers.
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

		// Then — notifications are delivered in the order given.
		mustNoError(t, err)
		mustEqual(t, []orderNotification{{OrderID: 1}, {OrderID: 2}}, created.calls)
	})

	t.Run("empty publish is a no-op", func(t *testing.T) {
		// Given — no handlers, no notifications.
		mtr, err := New()
		mustNoError(t, err)

		// When
		err = Publish[orderNotification](context.Background(), mtr)

		// Then
		mustNoError(t, err)
	})

	t.Run("stops on first failed notification by default", func(t *testing.T) {
		// Given — the handler always fails.
		errBoom := errors.New("boom")

		mtr, err := New(WithNotificationHandler(&stubNotificationHandler{err: errBoom}))
		mustNoError(t, err)

		// When
		err = Publish(context.Background(), mtr,
			orderNotification{OrderID: 1}, orderNotification{OrderID: 2})

		// Then — the second notification is not delivered.
		mustErrorIs(t, err, errBoom)
	})

	t.Run("dispatches runtime-typed events through the Publish method", func(t *testing.T) {
		// Given
		created := &stubNotificationHandler{name: "created"}

		mtr, err := New(WithNotificationHandler(created))
		mustNoError(t, err)

		// When — events arrive as any: their types are known only at runtime.
		events := []any{orderNotification{OrderID: 7}}

		err = mtr.Publish(context.Background(), events...)

		// Then
		mustNoError(t, err)
		mustLen(t, created.calls, 1)
		mustEqual(t, 7, created.calls[0].OrderID)
	})

	t.Run("skips events without subscribers", func(t *testing.T) {
		// Given — a second event type without subscribers: delivery is silent, without an error.
		created := &stubNotificationHandler{name: "created"}

		mtr, err := New(WithNotificationHandler(created))
		mustNoError(t, err)

		// When
		err = mtr.Publish(context.Background(),
			orderNotification{OrderID: 1},
			orderShippedNotification{OrderID: 2},
		)

		// Then — the subscribed event is delivered, the unsubscribed one is skipped.
		mustNoError(t, err)
		mustLen(t, created.calls, 1)
	})

	t.Run("stops on first handler error across events by default", func(t *testing.T) {
		// Given — the fail-fast strategy: the remaining events are not published.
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
		// Given — one live subscriber.
		created := &stubNotificationHandler{name: "created"}

		mtr, err := New(WithNotificationHandler(created))
		mustNoError(t, err)

		// When — a publish carries a nil event among the real ones.
		err = mtr.Publish(context.Background(), nil, orderNotification{OrderID: 3})

		// Then — the nil causes no panic, and the real event is delivered.
		mustNoError(t, err)
		mustLen(t, created.calls, 1)
	})
}

func TestNew(t *testing.T) {
	t.Run("rejects nil handlers", func(t *testing.T) {
		// Given — nil instead of a handler is the whole input.

		// When — every registration option receives its nil.
		_, errHandler := New(WithRequestHandler[pingRequest, string](nil))
		_, errFunc := New(WithRequestFunc[pingRequest, string](nil))
		_, errNotification := New(WithNotificationHandler[orderNotification](nil))
		_, errNotificationFunc := New(WithNotificationFunc[orderNotification](nil))

		// Then — every option reports ErrNilHandler.
		mustErrorIs(t, errHandler, ErrNilHandler)
		mustErrorIs(t, errFunc, ErrNilHandler)
		mustErrorIs(t, errNotification, ErrNilHandler)
		mustErrorIs(t, errNotificationFunc, ErrNilHandler)
	})

	t.Run("rejects nil interceptor and middleware", func(t *testing.T) {
		// Given — nil instead of a pipeline stage is the whole input.

		// When — each pipeline option receives its nil.
		_, errInterceptor := New(WithInterceptor(nil))
		_, errMiddleware := New(WithMiddleware(nil))

		// Then — each option reports its sentinel.
		mustErrorIs(t, errInterceptor, ErrNilInterceptor)
		mustErrorIs(t, errMiddleware, ErrNilMiddleware)
	})

	t.Run("rejects duplicate request handler", func(t *testing.T) {
		// Given — two handlers for one request type.
		first := WithRequestHandler[pingRequest, string](&stubPingHandler{res: "first"})
		second := WithRequestHandler[pingRequest, string](&stubPingHandler{res: "second"})

		// When
		_, err := New(first, second)

		// Then — the error names the option and points at the second call.
		mustErrorIs(t, err, ErrDuplicateHandler)
		mustContains(t, err.Error(), "option WithRequestHandler created at")
		mustContains(t, err.Error(), "mediatr_test.go")
	})

	t.Run("rejects duplicate registered by different options", func(t *testing.T) {
		// Given — two handlers for one request type registered by different
		// options: the key is the request type, the method of registration does not matter.
		byHandler := WithRequestHandler[pingRequest, string](&stubPingHandler{res: "first"})
		byFunc := WithRequestFunc[pingRequest, string]((&stubPingHandler{res: "second"}).Handle)

		// When
		_, err := New(byHandler, byFunc)

		// Then — the duplicate option is named.
		mustErrorIs(t, err, ErrDuplicateHandler)
		mustContains(t, err.Error(), "option WithRequestFunc created at")
	})

	t.Run("includes option creation site in error", func(t *testing.T) {
		// Given — a nil handler passed to an option.
		option := WithRequestHandler[pingRequest, string](nil)

		// When
		_, err := New(option)

		// Then — the error text contains the option name and its creation site.
		mustErrorIs(t, err, ErrNilHandler)
		mustContains(t, err.Error(), "option WithRequestHandler created at")
		mustContains(t, err.Error(), "mediatr_test.go")
	})

	t.Run("keeps first handler working after duplicate rejected", func(t *testing.T) {
		// Given — the duplicate registration is rejected and yields no mediator.
		mtr, err := New(
			WithRequestHandler[pingRequest, string](&stubPingHandler{res: "first"}),
			WithRequestHandler[pingRequest, string](&stubPingHandler{res: "second"}),
		)
		mustErrorIs(t, err, ErrDuplicateHandler)
		mustNil(t, mtr)

		// When — the same wiring without the duplicate.
		mtr, err = New(WithRequestHandler[pingRequest, string](&stubPingHandler{res: "first"}))
		mustNoError(t, err)

		// Then — the first handler dispatches.
		res, err := Send[pingRequest, string](context.Background(), mtr, pingRequest{})
		mustNoError(t, err)
		mustEqual(t, "first", res)
	})
}

func TestMediator_Nil(t *testing.T) {
	t.Run("functions reject nil mediator", func(t *testing.T) {
		// Given — a nil Mediator interface.

		// When — both package functions receive it.
		_, errSend := Send[pingRequest, string](context.Background(), nil, pingRequest{})
		errPublish := Publish[orderNotification](context.Background(), nil, orderNotification{})

		// Then — both report the sentinel.
		mustErrorIs(t, errSend, ErrNilMediator)
		mustErrorIs(t, errPublish, ErrNilMediator)
	})
}

func TestWithMiddleware(t *testing.T) {
	t.Run("wraps every handler call, first registered is outermost", func(t *testing.T) {
		// Given — two middleware and two subscribers; the trace records the order.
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

		// Then — a pipeline around every subscriber; the first middleware is the outermost.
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

		// When — the event is published through the method directly, as any.
		var event any = orderNotification{OrderID: 3}

		err = mtr.Publish(context.Background(), event)

		// Then
		mustNoError(t, err)
		mustEqual(t, []string{"mediatr.orderNotification"}, seen)
	})

	t.Run("skips handler when middleware short-circuits", func(t *testing.T) {
		// Given — the middleware does not call next.
		handler := &stubNotificationHandler{}

		mtr, err := New(
			WithNotificationHandler(handler),
			WithMiddleware(
				func(context.Context, any, Next) error { return nil }),
		)
		mustNoError(t, err)

		// When
		err = Publish(context.Background(), mtr, orderNotification{OrderID: 7})

		// Then — the handler is skipped, there is no error.
		mustNoError(t, err)
		mustEmpty(t, handler.calls)
	})

	t.Run("returns middleware error and stops delivery by default", func(t *testing.T) {
		// Given — fail-fast: a middleware error stops the publishing.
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

// mediatorFunc adapts functions to Mediator: for duplicate wrappers in decorator tests.
type mediatorFunc struct {
	send    func(ctx context.Context, request any) (any, error)
	publish func(ctx context.Context, notifications ...any) error
}

func (m mediatorFunc) Send(ctx context.Context, request any) (any, error) {
	return m.send(ctx, request)
}

func (m mediatorFunc) Publish(ctx context.Context, notifications ...any) error {
	return m.publish(ctx, notifications...)
}

// recordingDecorator returns a wrapper recording the call order into a shared log.
func recordingDecorator(name string, log *[]string) func(Mediator) Mediator {
	return func(next Mediator) Mediator {
		return mediatorFunc{
			send: func(ctx context.Context, request any) (any, error) {
				*log = append(*log, name+":send")

				return next.Send(ctx, request)
			},
			publish: func(ctx context.Context, notifications ...any) error {
				*log = append(*log, name+":publish")

				return next.Publish(ctx, notifications...)
			},
		}
	}
}

func TestWithOptions(t *testing.T) {
	t.Run("applies grouped options in order", func(t *testing.T) {
		// Given — a group of interceptors and a handler applied as one option.
		var log []string

		mtr, err := New(
			WithOptions(
				WithInterceptor(tracingInterceptor("outer", &log)),
				WithInterceptor(tracingInterceptor("inner", &log)),
				WithRequestHandler[pingRequest, string](&stubPingHandler{res: "pong"}),
			),
		)
		mustNoError(t, err)

		// When
		res, err := Send[pingRequest, string](context.Background(), mtr, pingRequest{})

		// Then — the group order is preserved: outer is the outermost.
		mustNoError(t, err)
		mustEqual(t, "pong", res)
		mustEqual(t, []string{
			"outer:before",
			"inner:before",
			"inner:after",
			"outer:after",
		}, log)
	})

	t.Run("propagates first sub-option error with its call site", func(t *testing.T) {
		// Given — a failing option inside the group.
		group := WithOptions(
			WithRequestHandler[pingRequest, string](nil),
		)

		// When
		_, err := New(group)

		// Then — the error surfaces with the creation site of the failing option, not of the group.
		mustErrorIs(t, err, ErrNilHandler)
		mustContains(t, err.Error(), "option WithRequestHandler created at")
	})

	t.Run("empty group is a no-op", func(t *testing.T) {
		// Given — an option group without sub-options.
		group := WithOptions()

		// When
		mtr, err := New(group)

		// Then — the empty group assembles a mediator without a single registration.
		mustNoError(t, err)
		_, err = Send[pingRequest, string](context.Background(), mtr, pingRequest{})
		mustErrorIs(t, err, ErrHandlerNotFound)
	})
}

func TestWithDecorator(t *testing.T) {
	t.Run("wraps mediator, first registered is outermost", func(t *testing.T) {
		// Given — two wrappers over one mediator with a handler.
		var log []string

		mtr, err := New(
			WithDecorator(recordingDecorator("first", &log)),
			WithDecorator(recordingDecorator("second", &log)),
			WithRequestHandler[pingRequest, string](&stubPingHandler{res: "pong"}),
		)
		mustNoError(t, err)

		// When
		res, err := Send[pingRequest, string](context.Background(), mtr, pingRequest{})

		// Then — the first registered one is the outermost; the handler received the request.
		mustNoError(t, err)
		mustEqual(t, "pong", res)
		mustEqual(t, []string{"first:send", "second:send"}, log)
	})

	t.Run("wraps publish as well", func(t *testing.T) {
		// Given
		var log []string

		created := &stubNotificationHandler{}

		mtr, err := New(
			WithDecorator(recordingDecorator("first", &log)),
			WithDecorator(recordingDecorator("second", &log)),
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

	t.Run("rejects nil decorator", func(t *testing.T) {
		// Given — a nil value passed instead of a wrapper function.
		decorator := WithDecorator(nil)

		// When
		_, err := New(decorator)

		// Then
		mustErrorIs(t, err, ErrNilDecorator)
		mustContains(t, err.Error(), "option WithDecorator created at")
	})

	t.Run("fails when decorator returns nil", func(t *testing.T) {
		// Given — a wrapper that forgot to return a mediator.
		decorator := WithDecorator(func(Mediator) Mediator { return nil })

		// When
		_, err := New(decorator)

		// Then
		mustContains(t, err.Error(), "decorator returned nil Mediator")
	})
}
