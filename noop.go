// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

package mediatr

import "context"

// Noop returns a mediator that silently discards all messages: Send responds with a zero
// result and no error, Publish responds with nil; handlers and pipelines do not run.
//
// Unlike an empty mediator from New() — which responds with ErrHandlerNotFound to any
// request — Noop always succeeds. It is useful as a stub in tests and for switching off
// a dependency in places where a mediator is passed in but is not supposed to do
// anything.
//
//	var mtr mediatr.Mediator = mediatr.Noop()
func Noop() Mediator {
	return noopMediator{}
}

// noopMediator is the Mediator implementation that discards all messages.
type noopMediator struct{}

func (noopMediator) Send(context.Context, any) (any, error) {
	return nil, nil
}

func (noopMediator) Publish(context.Context, ...any) error {
	return nil
}
