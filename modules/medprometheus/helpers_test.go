// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

package medprometheus

import (
	"errors"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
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
		t.Fatal("expected an error, got nil")
	}
}

// mustEqual fails the test if want != got.
func mustEqual[T comparable](t *testing.T, want, got T) {
	t.Helper()

	if want != got {
		t.Fatalf("expected %v, got %v", want, got)
	}
}

// mustContains fails the test if s does not contain substr.
func mustContains(t *testing.T, s, substr string) {
	t.Helper()

	if !strings.Contains(s, substr) {
		t.Fatalf("%q does not contain %q", s, substr)
	}
}

// mustErrorIs fails the test if err does not wrap target.
func mustErrorIs(t *testing.T, err, target error) {
	t.Helper()

	if !errors.Is(err, target) {
		t.Fatalf("expected %v, got %v", target, err)
	}
}

// counterValue returns the counter value of the metric family with the given
// label set, or -1 when the sample is missing. A histogram family answers
// with its sample count.
func counterValue(
	t *testing.T,
	reg *prometheus.Registry,
	name string,
	labels map[string]string,
) float64 {
	t.Helper()

	families, err := reg.Gather()
	mustNoError(t, err)

	for _, family := range families {
		if family.GetName() != name {
			continue
		}

		for _, metric := range family.GetMetric() {
			if !hasLabels(metric.GetLabel(), labels) {
				continue
			}

			if metric.GetCounter() != nil {
				return metric.GetCounter().GetValue()
			}

			if metric.GetHistogram() != nil {
				return float64(metric.GetHistogram().GetSampleCount())
			}
		}
	}

	return -1
}

// hasLabels reports whether the label pairs carry exactly the given labels.
func hasLabels(pairs []*dto.LabelPair, labels map[string]string) bool {
	if len(pairs) != len(labels) {
		return false
	}

	for _, pair := range pairs {
		value, ok := labels[pair.GetName()]
		if !ok || value != pair.GetValue() {
			return false
		}
	}

	return true
}
