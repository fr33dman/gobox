package relay

import (
	"strconv"
	"time"
)

// Config identifies the executable and target resources for one relay process.
type Config struct {
	Binary       string
	Mode         string
	Schema       string
	DatabaseURL  string
	Brokers      string
	BatchSize    int
	PollInterval time.Duration
}

// The test setup uses the schema name for every resource owned by one run.
func (cfg Config) args() []string {
	args := []string{
		"-mode=" + cfg.Mode,
		"-schema=" + cfg.Schema,
		"-topic-prefix=" + cfg.Schema,
		"-slot=" + cfg.Schema,
		"-publication=" + cfg.Schema,
	}

	if cfg.BatchSize > 0 {
		args = append(args, "-batch-size="+strconv.Itoa(cfg.BatchSize))
	}
	if cfg.PollInterval > 0 {
		args = append(args, "-poll-interval="+cfg.PollInterval.String())
	}

	return args
}
