// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

package medslog

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/xorcare/mediatr"
)

type pingRequest struct {
	Suffix string
}

type orderPlaced struct {
	OrderID int
}

// stubNotificationHandler records the notifications it receives.
type stubNotificationHandler struct {
	calls []orderPlaced
}

func (h *stubNotificationHandler) Handle(_ context.Context, n orderPlaced) error {
	h.calls = append(h.calls, n)

	return nil
}

func TestSendDecorator(t *testing.T) {
	t.Run("logs the start and the completion at Info", func(t *testing.T) {
		// Given — a capturing logger and a mediator with the logging option.
		logs := &capture{minimum: slog.LevelDebug}
		logger := slog.New(logs)

		mtr, err := mediatr.New(
			With(logger),
			mediatr.WithRequestFunc(
				func(context.Context, pingRequest) (string, error) { return "pong", nil }),
		)
		mustNoError(t, err)

		// When
		answer, err := mediatr.Send[pingRequest, string](context.Background(), mtr, pingRequest{})
		mustNoError(t, err)
		mustEqual(t, "pong", answer)

		// Then — two Info events: the start and the completion.
		started := logs.byMessage(msgRequestStarted)
		finished := logs.byMessage(msgRequestFinished)

		mustEqual(t, 1, len(started))
		mustEqual(t, 1, len(finished))
		mustEqual(t, slog.LevelInfo, started[0].Level)
		mustEqual(t, slog.LevelInfo, finished[0].Level)
		mustEqual(t, "medslog.pingRequest", attr(started[0], attrRequestType))
		mustEqual(t, "medslog.pingRequest", attr(finished[0], attrRequestType))
		mustContains(t, attr(finished[0], attrDuration), "s")
		mustEqual(t, "", attr(finished[0], attrErr))
	})

	t.Run("carries an error in the err field of the completion", func(t *testing.T) {
		// Given — a handler always failing.
		logs := &capture{minimum: slog.LevelDebug}
		logger := slog.New(logs)
		errBoom := errors.New("boom")

		mtr, err := mediatr.New(
			With(logger),
			mediatr.WithRequestFunc(
				func(context.Context, pingRequest) (string, error) { return "", errBoom }),
		)
		mustNoError(t, err)

		// When
		_, err = mediatr.Send[pingRequest, string](context.Background(), mtr, pingRequest{})

		// Then — the same Info completion event, with the error in the context.
		mustErrorIs(t, err, errBoom)

		finished := logs.byMessage(msgRequestFinished)
		mustEqual(t, 1, len(finished))
		mustEqual(t, slog.LevelInfo, finished[0].Level)
		mustEqual(t, "boom", attr(finished[0], attrErr))
		mustEqual(t, 0, len(logs.byMessage("mediatr: request failed")))
	})

	t.Run("logs a failed lookup as a failed request", func(t *testing.T) {
		// Given — no handler for the request type.
		logs := &capture{minimum: slog.LevelDebug}
		logger := slog.New(logs)

		mtr, err := mediatr.New(
			With(logger),
			mediatr.WithRequestFunc(
				func(context.Context, pingRequest) (string, error) { return "pong", nil }),
		)
		mustNoError(t, err)

		// When — a request with no registered handler.
		_, err = mediatr.Send[orderPlaced, any](context.Background(), mtr, orderPlaced{})

		// Then — the whole invocation is logged: the start and the completion
		// with the lookup error in the err field.
		mustError(t, err)
		mustEqual(t, 1, len(logs.byMessage(msgRequestStarted)))
		finished := logs.byMessage(msgRequestFinished)
		mustEqual(t, 1, len(finished))
		mustContains(t, attr(finished[0], attrErr), "not registered")
	})
}

func TestPublishAndDelivery(t *testing.T) {
	t.Run("logs the publication and every delivery at Debug", func(t *testing.T) {
		// Given — two subscribers of one type.
		logs := &capture{minimum: slog.LevelDebug}
		logger := slog.New(logs)

		first := &stubNotificationHandler{}
		second := &stubNotificationHandler{}

		mtr, err := mediatr.New(
			With(logger),
			mediatr.WithNotificationHandler(first),
			mediatr.WithNotificationHandler(second),
		)
		mustNoError(t, err)

		// When — one call with two notifications.
		err = mediatr.Publish(
			context.Background(),
			mtr,
			orderPlaced{OrderID: 1},
			orderPlaced{OrderID: 2},
		)
		mustNoError(t, err)

		// Then — one Debug pair for the publication, a Debug pair per delivery
		// (two subscribers x two notifications).
		mustEqual(t, 1, len(logs.byMessage(msgPublishStarted)))
		mustEqual(t, 1, len(logs.byMessage(msgPublishFinished)))

		started := logs.byMessage(msgDeliveryStarted)
		finished := logs.byMessage(msgDeliveryFinished)

		mustEqual(t, 4, len(started))
		mustEqual(t, 4, len(finished))
		mustEqual(t, slog.LevelDebug, started[0].Level)
		mustEqual(t, slog.LevelDebug, finished[0].Level)
		mustEqual(t, "medslog.orderPlaced", attr(started[0], attrNotificationType))
		mustEqual(t, 2, len(first.calls))
		mustEqual(t, 2, len(second.calls))
	})

	t.Run("carries a delivery error in the err field", func(t *testing.T) {
		// Given — a subscriber always failing.
		logs := &capture{minimum: slog.LevelDebug}
		logger := slog.New(logs)
		errBoom := errors.New("boom")

		mtr, err := mediatr.New(
			With(logger),
			mediatr.WithNotificationFunc(
				func(context.Context, orderPlaced) error { return errBoom }),
		)
		mustNoError(t, err)

		// When
		err = mediatr.Publish(context.Background(), mtr, orderPlaced{OrderID: 7})

		// Then — the error rides the completion events of both layers, the
		// delivery and the publication.
		mustErrorIs(t, err, errBoom)

		delivery := logs.byMessage(msgDeliveryFinished)
		mustEqual(t, 1, len(delivery))
		mustEqual(t, "boom", attr(delivery[0], attrErr))

		publication := logs.byMessage(msgPublishFinished)
		mustEqual(t, 1, len(publication))
		mustEqual(t, "boom", attr(publication[0], attrErr))
	})
}

func TestWith(t *testing.T) {
	t.Run("fails the assembly on a nil logger", func(t *testing.T) {
		// Given — no logger at all.

		// When
		_, err := mediatr.New(
			With(nil),
			mediatr.WithRequestFunc(
				func(context.Context, pingRequest) (string, error) { return "pong", nil }),
		)

		// Then — the failure surfaces from New, paired through WithOrError.
		mustError(t, err)
		mustContains(t, err.Error(), "medslog: nil logger")
	})

	t.Run("registers all three wrappers with one option", func(t *testing.T) {
		// Given — one option covering both directions.
		logs := &capture{minimum: slog.LevelDebug}
		logger := slog.New(logs)

		mtr, err := mediatr.New(
			With(logger),
			mediatr.WithRequestFunc(
				func(context.Context, pingRequest) (string, error) { return "pong", nil }),
			mediatr.WithNotificationFunc(
				func(context.Context, orderPlaced) error { return nil }),
		)
		mustNoError(t, err)

		// When
		_, err = mediatr.Send[pingRequest, string](context.Background(), mtr, pingRequest{})
		mustNoError(t, err)
		err = mediatr.Publish(context.Background(), mtr, orderPlaced{OrderID: 7})
		mustNoError(t, err)

		// Then — the request at Info, the publication and the delivery at Debug.
		mustEqual(t, slog.LevelInfo, logs.byMessage(msgRequestStarted)[0].Level)
		mustEqual(t, slog.LevelDebug, logs.byMessage(msgPublishStarted)[0].Level)
		mustEqual(t, slog.LevelDebug, logs.byMessage(msgDeliveryStarted)[0].Level)
	})
}
