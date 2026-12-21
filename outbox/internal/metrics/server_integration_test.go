//go:build integration

package metrics

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type observedListener struct {
	net.Listener
	closed chan struct{}
}

func (l *observedListener) Close() error {
	err := l.Listener.Close()
	close(l.closed)
	return err
}

func TestIntegrationShutdownDrainsActiveScrape(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	listener := &observedListener{Listener: ln, closed: make(chan struct{})}
	serveCtx, stop := context.WithCancel(ctx)
	defer stop()
	metrics := &Metrics{registry: prometheus.NewRegistry()}
	// Start shutdown inside the scrape and finish only once new connections are refused.
	metrics.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "drain_test", Help: "Whether the listener closed during the scrape.",
	}, func() float64 {
		stop()
		select {
		case <-listener.closed:
			return 1
		case <-ctx.Done():
			return 0
		}
	}))
	done := make(chan error, 1)
	go func() { done <- metrics.Serve(serveCtx, listener) }()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+ln.Addr().String()+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil || !strings.Contains(string(data), "drain_test 1\n") {
		t.Fatalf("incomplete scrape during shutdown: %q, error %v", data, err)
	}

	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("metrics server did not stop")
	}
}
