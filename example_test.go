// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

package mediatr_test

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/xorcare/mediatr"
)

// Example of registering a handler struct (the typical variant when using DI):
// the type parameters are stated explicitly.
func ExampleWithRequestHandler() {
	mtr, err := mediatr.New(
		mediatr.WithRequestHandler[getOrderQuery, order](getOrderHandler{}),
	)
	must(err)

	ord, err := mediatr.Send[getOrderQuery, order](context.Background(), mtr, getOrderQuery{ID: 1})
	if err != nil {
		log.Fatal(err)
	}

	fmt.Printf("%+v\n", ord)

	// Output:
	// {ID:1 Total:1500}
}

// Example of a notification: one event is delivered to all subscribers sequentially,
// in option order. The sender knows nothing about the subscribers.
func ExamplePublish() {
	mtr, err := mediatr.New(
		mediatr.WithNotificationHandler(emailNotifier{}),
		mediatr.WithNotificationHandler(auditLogger{}),
	)
	must(err)

	err = mediatr.Publish(context.Background(), mtr, orderPlacedEvent{OrderID: 7})
	if err != nil {
		log.Fatal(err)
	}

	// Output:
	// email: order 7 placed
	// audit: event for order 7
}

// Example of the basic scenario: a handler function (full type inference) and
// a request dispatch. The request and response types are stated explicitly in Send —
// Go cannot infer the response type from the concrete request type.
func ExampleSend() {
	mtr, err := mediatr.New(mediatr.WithRequestFunc(
		func(_ context.Context, cmd createOrderCmd) (int, error) {
			fmt.Printf("creating order %s x%d\n", cmd.Product, cmd.Quantity)

			return 42, nil // a real implementation would return a database id
		}))
	must(err)

	id, err := mediatr.Send[createOrderCmd, int](
		context.Background(), mtr, createOrderCmd{Product: "mug", Quantity: 3},
	)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println("order id:", id)

	// Output:
	// creating order mug x3
	// order id: 42
}

// Example of an interceptor pipeline: every handler call is wrapped by an interceptor.
// The first registered one is the outermost; handler takes the request explicitly,
// so the interceptor may modify it or pass a copy.
func ExampleSend_withInterceptor() {
	mtr, err := mediatr.New(
		mediatr.WithInterceptor(
			func(ctx context.Context, request any, handler mediatr.Handler) (any, error) {
				fmt.Println("logging: ->", request)

				res, err := handler(ctx, request)
				fmt.Println("logging: <-", res, err)

				return res, err
			}),
		mediatr.WithRequestFunc(
			func(context.Context, createOrderCmd) (int, error) {
				return 42, nil
			}),
	)
	must(err)

	id, err := mediatr.Send[createOrderCmd, int](
		context.Background(), mtr, createOrderCmd{Product: "mug", Quantity: 3},
	)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println("order id:", id)

	// Output:
	// logging: -> {mug 3}
	// logging: <- 42 <nil>
	// order id: 42
}

// Example of the default strategy — fail-fast: the first handler returning an error
// stops the publishing, its error is returned immediately, and the remaining
// subscribers do not run.
func ExamplePublish_failFast() {
	mtr, err := mediatr.New(
		mediatr.WithNotificationFunc(
			func(context.Context, orderPlacedEvent) error {
				fmt.Println("email: sent")

				return nil
			}),
		mediatr.WithNotificationFunc(
			func(context.Context, orderPlacedEvent) error {
				return errors.New("audit is down")
			}),
		mediatr.WithNotificationFunc(
			func(context.Context, orderPlacedEvent) error {
				fmt.Println("analytics: updated") // does not run after the error

				return nil
			}),
	)
	must(err)

	err = mediatr.Publish(context.Background(), mtr, orderPlacedEvent{OrderID: 7})
	fmt.Println("err:", err)

	// Output:
	// email: sent
	// err: audit is down
}

// Example of Noop: a mediator that silently discards all messages — a stub for tests
// and for switching off a dependency.
func ExampleNoop() {
	mtr := mediatr.Noop()

	res, err := mediatr.Send[createOrderCmd, int](
		context.Background(), mtr, createOrderCmd{Product: "mug", Quantity: 3},
	)
	fmt.Println(res, err)

	err = mediatr.Publish(context.Background(), mtr, orderPlacedEvent{OrderID: 7})
	fmt.Println(err)

	// Output:
	// 0 <nil>
	// <nil>
}

// Message types, handlers, and example helpers; they are moved to the end of the file
// so that it opens with the examples themselves. In real code they live next to the
// business logic: requests and events are plain structs without any package
// interfaces.
type (
	// createOrderCmd is a state-changing request dispatched through Send.
	createOrderCmd struct {
		Product  string
		Quantity int
	}

	// getOrderQuery is a read request, also dispatched through Send.
	getOrderQuery struct {
		ID int
	}

	order struct {
		ID    int
		Total int
	}

	// orderPlacedEvent is a notification (a "something happened" event) published
	// through Publish.
	orderPlacedEvent struct {
		OrderID int
	}
)

// must ends the example with a panic if mediator construction failed — that is an error
// in the example itself.
func must(err error) {
	if err != nil {
		panic(err)
	}
}

// getOrderHandler is a handler struct with dependencies; in real code it is assembled
// by a DI container.
type getOrderHandler struct{}

func (getOrderHandler) Handle(_ context.Context, q getOrderQuery) (order, error) {
	return order{ID: q.ID, Total: 1500}, nil
}

// emailNotifier and auditLogger are notification handler structs.
type emailNotifier struct{}

func (emailNotifier) Handle(_ context.Context, e orderPlacedEvent) error {
	fmt.Println("email: order", e.OrderID, "placed")

	return nil
}

type auditLogger struct{}

func (auditLogger) Handle(_ context.Context, e orderPlacedEvent) error {
	fmt.Println("audit: event for order", e.OrderID)

	return nil
}
