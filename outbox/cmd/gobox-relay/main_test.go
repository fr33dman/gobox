package main

import (
	"strings"
	"testing"
)

func TestMetricsAddressRequired(t *testing.T) {
	t.Parallel()

	cfg := config{metricsAddr: "  "}
	if err := cfg.validate(); err == nil || !strings.Contains(err.Error(), "metrics-addr") {
		t.Fatalf("expected metrics address error, got %v", err)
	}
}
