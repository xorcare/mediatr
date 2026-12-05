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

// Example of a send decorator: it wraps the whole dispatch — every Send call passes
// through it. The first registered one is the outermost; next takes the request
// explicitly, so the decorator may modify it or pass a copy.
func ExampleSend_withSendDecorator() {
	mtr, err := mediatr.New(
		mediatr.WithSendDecorator(
			func(next mediatr.Sender) mediatr.Sender {
				return decoratorFunc(func(ctx context.Context, request any) (any, error) {
					fmt.Println("logging: ->", request)

					res, err := next.Send(ctx, request)
					fmt.Println("logging: <-", res, err)

					return res, err
				})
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

// ExampleNewProxy resolves the wiring cycle "mediator → handler → repository →
// mediator": the proxy is a Mediator from the first line, the constructors capture
// it, and Assemble materializes the real mediator — with the decorators — into the
// very handle the application holds.
func ExampleNewProxy() {
	medProxy := mediatr.NewProxy()

	repo := &proxyRepository{medProxy: medProxy}

	mtr, err := medProxy.Assemble(
		mediatr.WithRequestFunc(func(ctx context.Context, cmd proxyOrder) (int, error) {
			if err := repo.Save(ctx, cmd); err != nil {
				return 0, err
			}

			return cmd.ID, nil
		}),
		mediatr.WithNotificationFunc(
			func(_ context.Context, e proxyOrderSaved) error {
				fmt.Println("subscriber: order", e.OrderID, "saved")

				return nil
			}),
		mediatr.WithSendDecorator(func(next mediatr.Sender) mediatr.Sender {
			return auditingSend{next}
		}),
		mediatr.WithPublishDecorator(func(next mediatr.Publisher) mediatr.Publisher {
			return auditingPublish{next}
		}),
	)
	must(err)

	id, err := mediatr.Send[proxyOrder, int](context.Background(), medProxy, proxyOrder{ID: 7})
	must(err)

	fmt.Println("saved order:", id)
	fmt.Println("returned handle is the direct chain:", mtr != medProxy)

	// Output:
	// decorator: send
	// decorator: publish
	// subscriber: order 7 saved
	// saved order: 7
	// returned handle is the direct chain: true
}

// proxyOrder is a state-changing request of the proxy example.
type proxyOrder struct {
	ID int
}

// proxyOrderSaved is the event the repository publishes when an order is stored.
type proxyOrderSaved struct {
	OrderID int
}

// proxyRepository is the dependency that closes the wiring cycle: it captures the
// proxy — a Mediator from the very first line — long before the assembly exists.
type proxyRepository struct {
	medProxy mediatr.Mediator
}

// Save stores the order and publishes the domain event through the proxy captured
// at construction.
func (r *proxyRepository) Save(ctx context.Context, order proxyOrder) error {
	return mediatr.Publish(ctx, r.medProxy, proxyOrderSaved{OrderID: order.ID})
}

// auditingSend is a request-dispatch decorator: it wraps whatever the proxy
// forwards to, so even the Send calls of the early holders pass through it.
type auditingSend struct {
	next mediatr.Sender
}

func (a auditingSend) Send(ctx context.Context, request any) (any, error) {
	fmt.Println("decorator: send")

	return a.next.Send(ctx, request)
}

// auditingPublish is a publication decorator: it wraps the whole publish call —
// one pass with all the events — wherever it comes from.
type auditingPublish struct {
	next mediatr.Publisher
}

func (a auditingPublish) Publish(ctx context.Context, notifications ...any) error {
	fmt.Println("decorator: publish")

	return a.next.Publish(ctx, notifications...)
}

// decoratorFunc adapts a function to the mediatr.Sender interface.
type decoratorFunc func(ctx context.Context, request any) (any, error)

func (f decoratorFunc) Send(ctx context.Context, request any) (any, error) {
	return f(ctx, request)
}
