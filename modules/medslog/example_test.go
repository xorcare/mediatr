// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

package medslog_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/xorcare/mediatr"

	"github.com/xorcare/mediatr/modules/medslog"
)

// Example of wiring the logging with one option: the request handler
// publishes the follow-up notification through the same bus, so one Send
// call unfolds the whole pipeline in the log — the request completion at
// Info, every inner event at Debug.
func ExampleWith() {
	logger := slog.New(printHandler{w: os.Stdout})

	// The mediator variable is captured before New completes: the request
	// handler publishes through the very bus it is registered in.
	var mtr mediatr.Mediator

	mtr, err := mediatr.New(
		medslog.With(logger),
		mediatr.WithRequestFunc(
			func(ctx context.Context, _ createOrderCmd) (int, error) {
				if err := mediatr.Publish(ctx, mtr, order{OrderID: 42}); err != nil {
					return 0, err
				}

				return 42, nil
			}),
		mediatr.WithNotificationFunc(
			func(_ context.Context, _ order) error {
				return nil
			}),
	)
	if err != nil {
		panic(err)
	}

	orderID, err := mediatr.Send[createOrderCmd, int](context.Background(), mtr, createOrderCmd{
		Product:  "mug",
		Quantity: 3,
	})
	if err != nil {
		panic(err)
	}

	fmt.Println("created order", orderID)

	// Output:
	// DEBUG mediatr: request started request_type=medslog_test.createOrderCmd
	// DEBUG mediatr: publication started
	// DEBUG mediatr: notification handling started notification_type=medslog_test.order
	// DEBUG mediatr: notification handling completed notification_type=medslog_test.order duration=0s
	// DEBUG mediatr: publication completed duration=0s
	// INFO mediatr: request completed request_type=medslog_test.createOrderCmd duration=0s
	// created order 42
}

type createOrderCmd struct {
	Product  string
	Quantity int
}

type order struct {
	OrderID int
}

// printHandler is a slog handler rendering each record as one line: the
// level, the message and the attributes as key=value pairs. It keeps the
// example readable without pulling in a real logging backend.
type printHandler struct {
	w io.Writer
}

func (h printHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h printHandler) Handle(_ context.Context, r slog.Record) error {
	var line strings.Builder

	_, _ = fmt.Fprintf(&line, "%s %s", r.Level, r.Message)

	r.Attrs(func(a slog.Attr) bool {
		value := a.Value.String()
		if a.Value.Kind() == slog.KindDuration {
			// The whole second is never reached in this example, so the
			// rounding keeps the output deterministic.
			value = a.Value.Duration().Round(time.Second).String()
		}

		_, _ = fmt.Fprintf(&line, " %s=%s", a.Key, value)

		return true
	})

	line.WriteByte('\n')

	_, err := io.WriteString(h.w, line.String())

	return err
}

// WithAttrs returns the handler itself: the example needs no preset attrs.
func (h printHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

// WithGroup returns the handler itself: the example needs no group prefix.
func (h printHandler) WithGroup(string) slog.Handler { return h }
