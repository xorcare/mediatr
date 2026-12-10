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

// stubPingHandler records the requests it receives and answers with res.
type stubPingHandler struct {
	res   string
	calls []pingRequest
}

func (h *stubPingHandler) Handle(_ context.Context, r pingRequest) (string, error) {
	h.calls = append(h.calls, r)

	return h.res, nil
}

// wire builds a mediator with the logging option and the request handler under
// test: one call, and the whole pipeline under logging is assembled.
func wire(
	logs *capture,
	handler func(context.Context, pingRequest) (string, error),
) mediatr.Mediator {
	mtr, err := mediatr.New(
		With(slog.New(logs)),
		mediatr.WithRequestFunc(handler),
	)
	if err != nil {
		panic(err)
	}

	return mtr
}

// fetch fails the test if the log contains no record with the message.
func fetch(t *testing.T, logs *capture, msg string) slog.Record {
	t.Helper()

	found := logs.byMessage(msg)

	if len(found) == 0 {
		t.Fatalf("no record with message %q", msg)
	}

	return found[0]
}

// refuse fails the test if the log contains a record with the message.
func refuse(t *testing.T, logs *capture, msg string) {
	t.Helper()

	if len(logs.byMessage(msg)) != 0 {
		t.Fatalf("unexpected record with message %q", msg)
	}
}

func TestSendDecorator(t *testing.T) {
	t.Run("logs the start at Debug and the completion at Info", func(t *testing.T) {
		// Given — a capturing logger and a mediator with the logging option.
		logs := &capture{minimum: slog.LevelDebug}
		mtr := wire(logs,
			func(context.Context, pingRequest) (string, error) { return "pong", nil })

		// When — one request dispatch through the decorator.
		answer, err := mediatr.Send[pingRequest, string](context.Background(), mtr, pingRequest{})
		mustNoError(t, err)
		mustEqual(t, "pong", answer)

		// Then — two events: the start at Debug, the completion at Info;
		// both carry the request type, the completion also the duration,
		// and no error, because the dispatch succeeded.
		started := fetch(t, logs, msgRequestStarted)
		finished := fetch(t, logs, msgRequestFinished)

		mustEqual(t, slog.LevelDebug, started.Level)
		mustEqual(t, slog.LevelInfo, finished.Level)
		mustEqual(t, "medslog.pingRequest", attr(started, attrRequestType))
		mustEqual(t, "medslog.pingRequest", attr(finished, attrRequestType))
		mustContains(t, attr(finished, attrDuration), "s")
		mustEqual(t, "", attr(finished, attrErr))

		refuse(t, logs, "mediatr: request failed")
	})

	t.Run("carries an error in the err field of the completion", func(t *testing.T) {
		// Given — a handler always failing.
		errBoom := errors.New("boom")
		logs := &capture{minimum: slog.LevelDebug}
		mtr := wire(logs,
			func(context.Context, pingRequest) (string, error) { return "", errBoom })

		// When — the dispatch through the failing handler.
		_, err := mediatr.Send[pingRequest, string](context.Background(), mtr, pingRequest{})
		mustErrorIs(t, err, errBoom)

		// Then — the same Info completion event, with the error in the context;
		// no separate failure event, because the failure has no level of its own.
		finished := fetch(t, logs, msgRequestFinished)
		mustEqual(t, slog.LevelInfo, finished.Level)
		mustEqual(t, "boom", attr(finished, attrErr))
		refuse(t, logs, "mediatr: request failed")
	})

	t.Run("logs a failed lookup as a failed request", func(t *testing.T) {
		// Given — no handler for the request type.
		logs := &capture{minimum: slog.LevelDebug}
		mtr := wire(logs,
			func(context.Context, pingRequest) (string, error) { return "pong", nil })

		// When — a request with no registered handler.
		_, err := mediatr.Send[orderPlaced, any](context.Background(), mtr, orderPlaced{})
		mustError(t, err)

		// Then — the whole invocation is logged: the start and the completion
		// with the lookup error in the err field.
		fetch(t, logs, msgRequestStarted)

		finished := fetch(t, logs, msgRequestFinished)
		mustContains(t, attr(finished, attrErr), "not registered")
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
		// (two subscribers x two notifications); each delivery carries the
		// notification type.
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

		// Then — the request completion at Info; the request start and the
		// publication and the delivery events at Debug.
		mustEqual(t, slog.LevelDebug, logs.byMessage(msgRequestStarted)[0].Level)
		mustEqual(t, slog.LevelInfo, logs.byMessage(msgRequestFinished)[0].Level)
		mustEqual(t, slog.LevelDebug, logs.byMessage(msgPublishStarted)[0].Level)
		mustEqual(t, slog.LevelDebug, logs.byMessage(msgDeliveryStarted)[0].Level)
	})

	t.Run("an info logger installs only the send decorator", func(t *testing.T) {
		// Given — a logger whose level drops every Debug event of the wrappers.
		logs := &capture{minimum: slog.LevelInfo}
		logger := slog.New(logs)

		handler := &stubPingHandler{res: "pong"}
		calls := &stubNotificationHandler{}

		mtr, err := mediatr.New(
			With(logger),
			mediatr.WithRequestHandler(handler),
			mediatr.WithNotificationHandler(calls),
		)
		mustNoError(t, err)

		// When — both directions are dispatched through the wrappers that
		// survived the level sampling.
		answer, err := mediatr.Send[pingRequest, string](context.Background(), mtr, pingRequest{})
		mustNoError(t, err)
		err = mediatr.Publish(context.Background(), mtr, orderPlaced{OrderID: 7})
		mustNoError(t, err)

		// Then — the handlers ran and the send completion made it at Info
		// (the Debug start was dropped by the logger); the pure-Debug
		// wrappers were not installed at all.
		mustEqual(t, "pong", answer)
		mustEqual(t, 1, len(calls.calls))
		mustEqual(t, 0, len(logs.byMessage(msgRequestStarted)))
		mustEqual(t, 1, len(logs.byMessage(msgRequestFinished)))
		mustEqual(t, 0, len(logs.byMessage(msgPublishStarted)))
		mustEqual(t, 0, len(logs.byMessage(msgDeliveryStarted)))
	})

	t.Run("an error logger installs no wrappers", func(t *testing.T) {
		// Given — a logger that drops everything below Error.
		logs := &capture{minimum: slog.LevelError}
		logger := slog.New(logs)

		mtr, err := mediatr.New(
			With(logger),
			mediatr.WithRequestFunc(
				func(context.Context, pingRequest) (string, error) { return "pong", nil }),
		)
		mustNoError(t, err)

		// When
		answer, err := mediatr.Send[pingRequest, string](context.Background(), mtr, pingRequest{})

		// Then — the dispatch succeeds with zero records: neither wrapper
		// survives the level sampling at Error.
		mustNoError(t, err)
		mustEqual(t, "pong", answer)
		mustEqual(t, 0, len(logs.records))
	})
}
