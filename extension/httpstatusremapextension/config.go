package httpstatusremapextension

import (
	"fmt"
	"strconv"

	"go.opentelemetry.io/collector/component"
)

// Config controls which HTTP response status codes are rewritten.
type Config struct {
	StatusCodes map[string]int `mapstructure:"status_codes"`
}

var _ component.Config = (*Config)(nil)

func NewDefaultConfig() *Config {
	return &Config{StatusCodes: map[string]int{}}
}

func (cfg *Config) Validate() error {
	if cfg == nil {
		return fmt.Errorf("config is nil")
	}
	for from, to := range cfg.StatusCodes {
		code, err := strconv.Atoi(from)
		if err != nil || code < 100 || code > 599 {
			return fmt.Errorf("status_codes: source code %q must be an integer between 100 and 599", from)
		}
		if to < 100 || to > 599 {
			return fmt.Errorf("status_codes: target code %d must be between 100 and 599", to)
		}
	}
	return nil
}
