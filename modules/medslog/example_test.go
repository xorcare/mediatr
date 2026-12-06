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

	"github.com/xorcare/mediatr"

	"github.com/xorcare/mediatr/modules/medslog"
)

type createOrderCmd struct {
	Product  string
	Quantity int
}

type orderPlacedEvent struct {
	OrderID int
}

// printHandler writes only the level and the message: durations vary between
// runs, so the example keeps the deterministic part of the records.
type printHandler struct {
	w io.Writer
}

func (h printHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h printHandler) Handle(_ context.Context, r slog.Record) error {
	_, err := fmt.Fprintf(h.w, "%s %s\n", r.Level, r.Message)

	return err
}

func (h printHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h printHandler) WithGroup(string) slog.Handler { return h }

// Example of wiring the logging with one option: every request dispatch and
// every notification delivery is logged with the start and the completion
// events.
func ExampleWith() {
	logger := slog.New(printHandler{w: os.Stdout})

	mtr, err := mediatr.New(
		medslog.With(logger),
		mediatr.WithRequestFunc(
			func(ctx context.Context, cmd createOrderCmd) (int, error) {
				return 42, nil
			}),
		mediatr.WithNotificationFunc(
			func(_ context.Context, e orderPlacedEvent) error {
				return nil
			}),
	)
	if err != nil {
		panic(err)
	}

	_, err = mediatr.Send[createOrderCmd, int](context.Background(), mtr, createOrderCmd{
		Product:  "mug",
		Quantity: 3,
	})
	if err != nil {
		panic(err)
	}

	err = mediatr.Publish(context.Background(), mtr, orderPlacedEvent{OrderID: 42})
	if err != nil {
		panic(err)
	}

	// Output:
	// INFO mediatr: request started
	// INFO mediatr: request completed
	// DEBUG mediatr: publication started
	// DEBUG mediatr: notification handling started
	// DEBUG mediatr: notification handling completed
	// DEBUG mediatr: publication completed
}
