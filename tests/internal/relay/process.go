// Package relay runs the GoBoX relay binary for test scenarios.
package relay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"time"
)

const stopTimeout = 5 * time.Second

// Config identifies the executable and target resources for one relay process.
type Config struct {
	Binary       string
	Mode         string
	Schema       string
	TopicPrefix  string
	Slot         string
	Publication  string
	DatabaseURL  string
	Brokers      string
	BatchSize    int
	PollInterval time.Duration
}

// Process owns a relay process and exposes a context canceled when it exits.
type Process struct {
	ctx  context.Context
	stop func() (string, error)
}

// Start runs the relay. The caller must call Stop to release it.
func Start(ctx context.Context, cfg Config) (*Process, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Supply the same connection settings as the clients used by the scenario.
	args := []string{"-mode=" + cfg.Mode, "-schema=" + cfg.Schema, "-topic-prefix=" + cfg.TopicPrefix}
	if cfg.Slot != "" {
		args = append(args, "-slot="+cfg.Slot)
	}
	if cfg.Publication != "" {
		args = append(args, "-publication="+cfg.Publication)
	}
	if cfg.BatchSize > 0 {
		args = append(args, "-batch-size="+strconv.Itoa(cfg.BatchSize))
	}
	if cfg.PollInterval > 0 {
		args = append(args, "-poll-interval="+cfg.PollInterval.String())
	}

	var logs bytes.Buffer
	cmd := exec.Command(cfg.Binary, args...)
	cmd.Env = append(cmd.Environ(), "GOBOX_DATABASE_URL="+cfg.DatabaseURL, "GOBOX_KAFKA_BROKERS="+cfg.Brokers)
	cmd.Stdout, cmd.Stderr = &logs, &logs
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start relay: %w", err)
	}

	// Wait exactly once. Closing done publishes the exit result and completed log buffer.
	processCtx, cancel := context.WithCancelCause(ctx)
	done := make(chan struct{})
	var exitErr error
	go func() {
		exitErr = cmd.Wait()
		if exitErr == nil {
			cancel(errors.New("relay exited"))
		} else {
			cancel(fmt.Errorf("relay exited: %w", exitErr))
		}
		close(done)
	}()

	return &Process{ctx: processCtx, stop: sync.OnceValues(func() (string, error) {
		err := stopProcess(cmd, done, &exitErr)
		return logs.String(), err
	})}, nil
}

// Context returns the scenario context with an additional cancellation on relay exit.
func (p *Process) Context() context.Context {
	return p.ctx
}

// Stop stops and reaps the relay, returning its captured output and exit error.
func (p *Process) Stop() (string, error) {
	return p.stop()
}

// stopProcess waits for a graceful shutdown before killing a stuck process.
func stopProcess(cmd *exec.Cmd, done <-chan struct{}, exitErr *error) error {
	select {
	case <-done:
		if *exitErr != nil {
			return fmt.Errorf("relay exited before shutdown: %w", *exitErr)
		}
		return errors.New("relay exited before shutdown")
	default:
	}

	_ = cmd.Process.Signal(os.Interrupt)
	timer := time.NewTimer(stopTimeout)
	defer timer.Stop()
	select {
	case <-done:
		return *exitErr
	case <-timer.C:
		_ = cmd.Process.Kill()
		<-done
		return errors.New("relay did not stop after interrupt")
	}
}
