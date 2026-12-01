// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

package mediatr

import (
	"context"
	"testing"
)

func TestNoop(t *testing.T) {
	type cmd struct{ N int }

	t.Run("send returns zero response without error", func(t *testing.T) {
		// Given
		mtr := Noop()

		// When
		res, err := Send[cmd, int](context.Background(), mtr, cmd{N: 1})

		// Then
		mustNoError(t, err)
		mustZero(t, res)
	})

	t.Run("send returns nil for any response", func(t *testing.T) {
		// Given
		mtr := Noop()

		// When
		res, err := Send[cmd, any](context.Background(), mtr, cmd{N: 1})

		// Then
		mustNoError(t, err)
		mustNil(t, res)
	})

	t.Run("publish returns nil without handlers", func(t *testing.T) {
		// Given
		mtr := Noop()

		// When
		err := mtr.Publish(context.Background(), orderNotification{OrderID: 1})

		// Then
		mustNoError(t, err)
	})

	t.Run("silent unlike empty New mediator", func(t *testing.T) {
		// Given — an empty New() fails on any request; Noop does not.
		empty, err := New()
		mustNoError(t, err)

		// When / Then
		_, emptyErr := Send[cmd, int](context.Background(), empty, cmd{})
		mustErrorIs(t, emptyErr, ErrHandlerNotFound)

		_, noopErr := Send[cmd, int](context.Background(), Noop(), cmd{})
		mustNoError(t, noopErr)
	})
}
