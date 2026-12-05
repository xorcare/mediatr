// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

package medrecover

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"testing"

	"github.com/xorcare/mediatr"
)

type pingRequest struct {
	Suffix string
}

type orderPlaced struct {
	OrderID int
}

func TestDecorateSendRecovery(t *testing.T) {
	t.Run("converts handler panic to PanicError", func(t *testing.T) {
		// Given
		mtr, err := mediatr.New(
			mediatr.WithSendDecorator(DecorateSend),
			mediatr.WithRequestFunc(
				func(context.Context, pingRequest) (string, error) {
					panic("boom")
				}),
		)
		mustNoError(t, err)

		// When
		_, err = mediatr.Send[pingRequest, string](context.Background(), mtr, pingRequest{})

		// Then — the panic became an error with the value and the stack of the panic site.
		var panicErr *PanicError

		mustErrorAs(t, err, &panicErr)
		mustEqual(t, "boom", panicErr.Value)
		mustContains(t, panicErr.Stack, "medrecover_test.go")
		mustContains(t, err.Error(), "mediatr: recovered panic: boom")
	})

	t.Run("converts runtime error panic", func(t *testing.T) {
		// Given — a write into a nil map: a panic with a runtime.Error.
		mtr, err := mediatr.New(
			mediatr.WithSendDecorator(DecorateSend),
			mediatr.WithRequestFunc(
				func(context.Context, pingRequest) (string, error) {
					var m map[string]int

					m["key"] = 1 //nolint:staticcheck // the panic is the point of the test

					return "ok", nil
				}),
		)
		mustNoError(t, err)

		// When
		_, err = mediatr.Send[pingRequest, string](context.Background(), mtr, pingRequest{})

		// Then — the panic value implements runtime.Error.
		var panicErr *PanicError

		mustErrorAs(t, err, &panicErr)

		runtimeErr, ok := panicErr.Value.(runtime.Error)
		mustTrue(t, ok)
		mustError(t, runtimeErr)
	})

	t.Run("unwraps error panic value", func(t *testing.T) {
		// Given — a wrapped error was passed to the panic.
		errTarget := errors.New("root cause")

		mtr, err := mediatr.New(
			mediatr.WithSendDecorator(DecorateSend),
			mediatr.WithRequestFunc(
				func(context.Context, pingRequest) (string, error) {
					panic(fmt.Errorf("wrapped: %w", errTarget))
				}),
		)
		mustNoError(t, err)

		// When
		_, err = mediatr.Send[pingRequest, string](context.Background(), mtr, pingRequest{})

		// Then — errors.Is travels through PanicError to the original error.
		mustErrorIs(t, err, errTarget)
	})

	t.Run("passes successful call through", func(t *testing.T) {
		// Given
		mtr, err := mediatr.New(
			mediatr.WithSendDecorator(DecorateSend),
			mediatr.WithRequestFunc(
				func(context.Context, pingRequest) (string, error) { return "pong", nil }),
		)
		mustNoError(t, err)

		// When
		res, err := mediatr.Send[pingRequest, string](context.Background(), mtr, pingRequest{})

		// Then
		mustNoError(t, err)
		mustEqual(t, "pong", res)
	})
}

func TestMiddleware(t *testing.T) {
	t.Run("converts subscriber panic and stops delivery", func(t *testing.T) {
		// Given — the first subscriber panics; fail-fast stops the delivery to the second one.
		secondCalled := false

		mtr, err := mediatr.New(
			mediatr.WithMiddleware(Middleware()),
			mediatr.WithNotificationFunc(
				func(context.Context, orderPlaced) error { panic("boom") }),
			mediatr.WithNotificationFunc(
				func(context.Context, orderPlaced) error {
					secondCalled = true

					return nil
				}),
		)
		mustNoError(t, err)

		// When
		err = mediatr.Publish(context.Background(), mtr, orderPlaced{OrderID: 7})

		// Then
		var panicErr *PanicError

		mustErrorAs(t, err, &panicErr)
		mustEqual(t, "boom", panicErr.Value)
		mustFalse(t, secondCalled)
	})
}

func TestWith(t *testing.T) {
	type orderPlaced struct{ OrderID int }

	t.Run("recovers panics in both directions", func(t *testing.T) {
		// Given — one option: panics are recovered in requests as well as in notifications.
		mtr, err := mediatr.New(
			With(),
			mediatr.WithRequestFunc(
				func(context.Context, pingRequest) (string, error) { panic("boom") }),
			mediatr.WithNotificationFunc(
				func(context.Context, orderPlaced) error { panic("boom") }),
		)
		mustNoError(t, err)

		// When
		_, sendErr := mediatr.Send[pingRequest, string](context.Background(), mtr, pingRequest{})

		publishErr := mediatr.Publish(context.Background(), mtr, orderPlaced{OrderID: 7})

		// Then — both panics became errors.
		var panicErr *PanicError

		mustErrorAs(t, sendErr, &panicErr)
		mustErrorAs(t, publishErr, &panicErr)
	})
}

func TestDecorateSend(t *testing.T) {
	t.Run("recovers panic outside the handler pipeline", func(t *testing.T) {
		// Given — an INNER decorator panics: the medrecover decorator is outside
		// and is the last line of defense.
		mtr, err := mediatr.New(
			mediatr.WithSendDecorator(DecorateSend),
			mediatr.WithSendDecorator(
				func(next mediatr.Sender) mediatr.Sender {
					return panickingSender{}
				}),
			mediatr.WithRequestFunc(
				func(context.Context, pingRequest) (string, error) { return "pong", nil }),
		)
		mustNoError(t, err)

		// When
		_, err = mediatr.Send[pingRequest, string](context.Background(), mtr, pingRequest{})

		// Then
		var panicErr *PanicError

		mustErrorAs(t, err, &panicErr)
		mustEqual(t, "outer boom", panicErr.Value)
	})
}

func TestDecoratePublish(t *testing.T) {
	t.Run("recovers panic outside the subscriber pipelines", func(t *testing.T) {
		// Given — an outer notification middleware panics: the medrecover middleware
		// is inside and does not see it; the publish decorator is the last line of
		// defense.
		mtr, err := mediatr.New(
			mediatr.WithPublishDecorator(DecoratePublish),
			mediatr.WithMiddleware(
				func(context.Context, any, mediatr.Next) error { panic("mw boom") }),
			mediatr.WithNotificationFunc(
				func(context.Context, orderPlaced) error { return nil }),
		)
		mustNoError(t, err)

		// When
		err = mediatr.Publish(context.Background(), mtr, orderPlaced{OrderID: 7})

		// Then
		var panicErr *PanicError

		mustErrorAs(t, err, &panicErr)
		mustEqual(t, "mw boom", panicErr.Value)
	})
}

// panickingSender panics on every dispatch: an inner layer of the send chain.
type panickingSender struct{}

func (panickingSender) Send(context.Context, any) (any, error) {
	panic("outer boom")
}
