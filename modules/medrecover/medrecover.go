// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

// Package medrecover provides an interceptor, a middleware, and decorators for the
// mediatr pipelines: they turn a handler panic into an error with a stack, keeping
// it from taking down the caller goroutine. Panics are not divided into "right" and
// "wrong" ones: any value becomes a *PanicError.
package medrecover

import (
	"context"
	"fmt"
	"runtime"

	"github.com/xorcare/mediatr"
)

// PanicError is a recovered panic: the original value and the stack captured at
// the point of occurrence. Check with errors.As; if an error was passed to the panic,
// errors.Is/As travel through it (Unwrap).
type PanicError struct {
	// Value is the panic value.
	Value any

	// Stack is the stack trace captured at the moment of the panic (runtime/debug.Stack).
	Stack string
}

// Error returns the panic value and the stack as one text — the stack reaches the logs
// together with the message.
func (e *PanicError) Error() string {
	return fmt.Sprintf("mediatr: recovered panic: %v\n%s", e.Value, e.Stack)
}

// Unwrap returns the error if an error was passed to the panic; nil otherwise.
func (e *PanicError) Unwrap() error {
	err, _ := e.Value.(error)

	return err
}

// Interceptor returns a Send pipeline interceptor: a handler panic becomes
// a *PanicError; a successful call passes through unchanged.
func Interceptor() mediatr.Interceptor {
	return func(ctx context.Context, request any, handler mediatr.Handler) (any, error) {
		return guard(func() (any, error) {
			return handler(ctx, request)
		})
	}
}

// Middleware returns a Publish notification pipeline middleware: a subscriber panic
// becomes a *PanicError and follows the publish error strategy — fail-fast stops
// the delivery to the remaining subscribers.
func Middleware() mediatr.Middleware {
	return func(ctx context.Context, notification any, next mediatr.Next) error {
		_, err := guard(func() (any, error) {
			return nil, next(ctx)
		})

		return err
	}
}

// With registers all medrecover wrappers as one option: the request interceptor,
// the notification middleware, and the send and publish decorators.
//
//	mtr, err := mediatr.New(
//	    medrecover.With(),
//	    ...,
//	)
func With() mediatr.Option {
	return mediatr.WithOptions(
		mediatr.WithInterceptor(Interceptor()),
		mediatr.WithMiddleware(Middleware()),
		mediatr.WithSendDecorator(DecorateSend),
		mediatr.WithPublishDecorator(DecoratePublish),
	)
}

// DecorateSend wraps the request dispatch: a panic in Send outside the handler
// pipeline — in outer interceptors, in other wrappers, in the mediator itself —
// becomes a *PanicError. This is the last line of defense; pass it to
// WithSendDecorator directly:
//
//	mtr, err := mediatr.New(
//	    mediatr.WithSendDecorator(medrecover.DecorateSend),
//	    ...,
//	)
func DecorateSend(next mediatr.Sender) mediatr.Sender {
	return recoveredSender{next: next}
}

// DecoratePublish wraps the publication: a panic in Publish outside the subscriber
// pipelines — in outer middleware, in the delivery loop, in other wrappers, in the
// mediator itself — becomes a *PanicError. This is the last line of defense; pass it
// to WithPublishDecorator directly:
//
//	mtr, err := mediatr.New(
//	    mediatr.WithPublishDecorator(medrecover.DecoratePublish),
//	    ...,
//	)
func DecoratePublish(next mediatr.Publisher) mediatr.Publisher {
	return recoveredPublisher{next: next}
}

// guard runs the call under recover protection. The completed flag distinguishes
// a panic(nil) from no panic at all (Go before 1.21 or GODEBUG=panicnil): recover
// returns nil in both cases. The stack is captured in the deferred function — the
// trace still contains the panic site. The buffer is bounded: a pathological stack
// longer than 64 KiB is truncated instead of growing the error without limit.
func guard(call func() (any, error)) (result any, err error) {
	completed := false

	defer func() {
		v := recover()
		if completed && v == nil {
			return
		}

		buf := make([]byte, 64<<10)
		n := runtime.Stack(buf, false /* all goroutines */)
		err = &PanicError{Value: v, Stack: string(buf[:n])}
		result = nil
	}()

	result, err = call()
	completed = true

	return result, err
}

// recoveredSender is the request dispatch under recover protection.
type recoveredSender struct {
	next mediatr.Sender
}

func (s recoveredSender) Send(ctx context.Context, request any) (any, error) {
	return guard(func() (any, error) {
		return s.next.Send(ctx, request)
	})
}

// recoveredPublisher is the publication under recover protection.
type recoveredPublisher struct {
	next mediatr.Publisher
}

func (p recoveredPublisher) Publish(ctx context.Context, notifications ...any) error {
	_, err := guard(func() (any, error) {
		return nil, p.next.Publish(ctx, notifications...)
	})

	return err
}
