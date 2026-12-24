package telemetry

import (
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"net/url"
	"os"
)

const (
	environmentFile = "/etc/kontor/environment.json"
	healthAddress   = ":13133"
)

var levels = map[string]slog.Level{
	"debug": slog.LevelDebug,
	"info":  slog.LevelInfo,
	"warn":  slog.LevelWarn,
	"error": slog.LevelError,
}

// environment holds the settings of the environment that the package reads.
// The file has further keys, which belong to other packages.
type environment struct {
	Telemetry struct {
		Collector  string   `json:"collector"`
		TraceRatio *float64 `json:"trace_ratio"`
		LogLevel   string   `json:"log_level"`
	} `json:"telemetry"`
}

type settings struct {
	collector *url.URL
	ratio     float64
	level     slog.Level
}

func load(file string) (settings, error) {
	var s settings
	data, err := os.ReadFile(file)
	if err != nil {
		return s, fmt.Errorf("telemetry: %w", err)
	}
	var env environment
	if err := json.Unmarshal(data, &env); err != nil {
		return s, fmt.Errorf("telemetry: %s: %w", file, err)
	}
	s.collector, err = url.Parse(env.Telemetry.Collector)
	if err != nil || s.collector.Scheme != "https" || s.collector.Host == "" {
		return s, fmt.Errorf("telemetry: the address of the collector %q is no https address", env.Telemetry.Collector)
	}
	if ratio := env.Telemetry.TraceRatio; ratio == nil || *ratio < 0 || *ratio > 1 {
		return s, fmt.Errorf("telemetry: %s names no share of sampled traces from 0 to 1", file)
	}
	s.ratio = *env.Telemetry.TraceRatio
	level, ok := levels[env.Telemetry.LogLevel]
	if !ok {
		return s, fmt.Errorf("telemetry: the log level %q is unknown", env.Telemetry.LogLevel)
	}
	s.level = level
	return s, nil
}
