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
	"strings"
	"testing"
)

// mustNoError fails the test if err is not nil.
func mustNoError(t *testing.T, err error) {
	t.Helper()

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// mustContains fails the test if s does not contain substr.
func mustContains(t *testing.T, s, substr string) {
	t.Helper()

	if !strings.Contains(s, substr) {
		t.Fatalf("%q does not contain %q", s, substr)
	}
}

// mustEqual fails the test if want != got.
func mustEqual[T comparable](t *testing.T, want, got T) {
	t.Helper()

	if want != got {
		t.Fatalf("expected %v, got %v", want, got)
	}
}

// capture is a slog handler collecting every record it is given.
type capture struct {
	records []slog.Record
	minimum slog.Level
}

// Enabled reports whether the level passes the capture minimum.
func (h *capture) Enabled(_ context.Context, l slog.Level) bool {
	return l >= h.minimum
}

// Handle appends the record.
func (h *capture) Handle(_ context.Context, r slog.Record) error {
	h.records = append(h.records, r)

	return nil
}

// WithAttrs returns the handler itself: attributes are not needed.
func (h *capture) WithAttrs([]slog.Attr) slog.Handler { return h }

// WithGroup returns the handler itself: groups are not needed.
func (h *capture) WithGroup(string) slog.Handler { return h }

// byMessage returns the records logged with the message.
func (h *capture) byMessage(msg string) []slog.Record {
	var found []slog.Record

	for _, r := range h.records {
		if r.Message == msg {
			found = append(found, r)
		}
	}

	return found
}

// attr returns the string value of the record attribute with the key, or ""
// when missing. The attributes are flat: the mediatr group is attached to the
// logger and applied at rendering time, so the records carry the keys bare.
func attr(r slog.Record, key string) string {
	var value string

	r.Attrs(func(a slog.Attr) bool {
		if a.Key == key {
			value = a.Value.String()

			return false
		}

		return true
	})

	return value
}

// mustError fails the test if err is nil.
func mustError(t *testing.T, err error) {
	t.Helper()

	if err == nil {
		t.Fatal("expected an error, got nil")
	}
}

// mustErrorIs fails the test if err does not wrap target.
func mustErrorIs(t *testing.T, err, target error) {
	t.Helper()

	if !errors.Is(err, target) {
		t.Fatalf("expected %v, got %v", target, err)
	}
}
