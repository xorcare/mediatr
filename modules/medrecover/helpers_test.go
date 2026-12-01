// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

package medrecover

// Local assertions for tests: they add no dependencies on third-party packages.

import (
	"errors"
	"reflect"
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

// mustErrorAs fails the test if the err chain does not contain an error of type *T.
func mustErrorAs[T error](t *testing.T, err error, target *T) {
	t.Helper()

	if !errors.As(err, target) {
		t.Fatalf("error %v does not match type %T", err, *target)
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

// mustTrue fails the test if the condition is false.
func mustTrue(t *testing.T, cond bool) {
	t.Helper()

	if !cond {
		t.Fatal("expected true, got false")
	}
}

// mustFalse fails the test if the condition is true.
func mustFalse(t *testing.T, cond bool) {
	t.Helper()

	if cond {
		t.Fatal("expected false, got true")
	}
}
