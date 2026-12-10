// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

package medotel_test

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"strings"

	"github.com/xorcare/mediatr"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/xorcare/mediatr/modules/medotel"
)

// Example of wiring the tracing with one option: the request dispatch and the
// subscriber delivery each get one span, named after the message type by the
// custom namer. The request handler publishes the follow-up notification
// through the same bus, so both spans share the trace.
func ExampleWith() {
	rec := tracetest.NewSpanRecorder()

	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	defer func() { _ = tp.Shutdown(context.Background()) }()

	// The mediator variable is captured before New completes: the request
	// handler publishes through the very bus it is registered in.
	var mtr mediatr.Mediator

	mtr, err := mediatr.New(
		medotel.With(tp.Tracer("example"), medotel.WithSpanNamer(
			func(t reflect.Type) string {
				return t.Name()
			})),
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

	_, err = mediatr.Send[createOrderCmd, int](context.Background(), mtr, createOrderCmd{
		Product:  "mug",
		Quantity: 3,
	})
	if err != nil {
		panic(err)
	}

	names := make([]string, 0, 2)
	for _, span := range rec.Ended() {
		names = append(names, span.Name())
	}

	sort.Strings(names)
	fmt.Println("spans:", strings.Join(names, ", "))

	// Output:
	// spans: createOrderCmd, order
}

type createOrderCmd struct {
	Product  string
	Quantity int
}

type order struct {
	OrderID int
}
