// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

package mediatr

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

// Local assertions for tests: they add no dependencies on third-party packages.

// mustNoError fails the test if err is not nil.
func mustNoError(t *testing.T, err error) {
	t.Helper()

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// mustError fails the test if err is nil.
func mustError(t *testing.T, err error) {
	t.Helper()

	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

// mustErrorIs fails the test if the err chain does not contain target.
func mustErrorIs(t *testing.T, err, target error) {
	t.Helper()

	if !errors.Is(err, target) {
		t.Fatalf("error %v does not match target %v", err, target)
	}
}

// mustNotErrorIs fails the test if the err chain contains target.
func mustNotErrorIs(t *testing.T, err, target error) {
	t.Helper()

	if errors.Is(err, target) {
		t.Fatalf("error %v unexpectedly matches target %v", err, target)
	}
}

// mustEqual fails the test if the values are not deeply equal; the arguments must
// have the same type — enforced by the compiler.
func mustEqual[T any](t *testing.T, want, got T) {
	t.Helper()

	if !reflect.DeepEqual(want, got) {
		t.Fatalf("not equal:\nwant: %#v\n got: %#v", want, got)
	}
}

// mustContains fails the test if the string s does not contain substr.
func mustContains(t *testing.T, s, substr string) {
	t.Helper()

	if !strings.Contains(s, substr) {
		t.Fatalf("%q does not contain %q", s, substr)
	}
}

// mustLen fails the test if the length (array, slice, map, string, channel) is not n.
func mustLen(t *testing.T, v any, n int) {
	t.Helper()

	if got := reflect.ValueOf(v).Len(); got != n {
		t.Fatalf("length %d, want %d", got, n)
	}
}

// mustEmpty fails the test if the value length is not zero.
func mustEmpty(t *testing.T, v any) {
	t.Helper()

	if got := reflect.ValueOf(v).Len(); got != 0 {
		t.Fatalf("not empty: length %d", got)
	}
}

// mustNil fails the test if the value is not nil.
func mustNil(t *testing.T, v any) {
	t.Helper()

	if !isNil(v) {
		t.Fatalf("expected nil, got %#v", v)
	}
}

func isNil(v any) bool {
	if v == nil {
		return true
	}

	rv := reflect.ValueOf(v)

	return (rv.Kind() == reflect.Pointer || rv.Kind() == reflect.Interface ||
		rv.Kind() == reflect.Slice || rv.Kind() == reflect.Map) && rv.IsNil()
}

// mustZero fails the test if the value is not the zero value of its type.
func mustZero(t *testing.T, v any) {
	t.Helper()

	if v == nil {
		return
	}

	if rv := reflect.ValueOf(v); !rv.IsZero() {
		t.Fatalf("expected zero value, got %#v", v)
	}
}
