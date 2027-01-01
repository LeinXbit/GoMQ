package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func noEnv(string) (string, bool) { return "", false }

func TestDefaultsValid(t *testing.T) {
	cfg := Defaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config must be valid, got: %v", err)
	}
}

func TestSampleConfigMatchesDefaults(t *testing.T) {
	cfg, err := Load("../../configs/gomq.yaml", noEnv, Overrides{})
	if err != nil {
		t.Fatalf("load sample config: %v", err)
	}
	want := Defaults()
	if *cfg != want {
		t.Fatalf("sample config differs from defaults:\n got: %+v\nwant: %+v", *cfg, want)
	}
}

func TestLoadYAMLPartialOverridesDefaults(t *testing.T) {
	path := writeTempConfig(t, `
broker:
  port: 19092
storage:
  sync_policy: sync
  flush_interval: 250ms
log:
  level: debug
  format: json
`)
	cfg, err := Load(path, noEnv, Overrides{})
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Broker.Port != 19092 {
		t.Errorf("broker.port = %d, want 19092", cfg.Broker.Port)
	}
	if cfg.Broker.Host != "127.0.0.1" {
		t.Errorf("broker.host = %q, want default 127.0.0.1", cfg.Broker.Host)
	}
	if cfg.Storage.SyncPolicy != "sync" {
		t.Errorf("storage.sync_policy = %q, want sync", cfg.Storage.SyncPolicy)
	}
	if cfg.Storage.FlushInterval.Std() != 250*time.Millisecond {
		t.Errorf("storage.flush_interval = %s, want 250ms", cfg.Storage.FlushInterval)
	}
	if cfg.Log.Level != "debug" || cfg.Log.Format != "json" {
		t.Errorf("log = %+v, want debug/json", cfg.Log)
	}
}

func TestEmptyYAMLFileUsesDefaults(t *testing.T) {
	path := writeTempConfig(t, "")
	cfg, err := Load(path, noEnv, Overrides{})
	if err != nil {
		t.Fatalf("load empty config: %v", err)
	}
	if *cfg != Defaults() {
		t.Fatalf("empty file must keep defaults, got %+v", *cfg)
	}
}

func TestLegacyProducerBatchTimeoutAcceptedAndIgnored(t *testing.T) {
	path := writeTempConfig(t, `
producer:
  batch_size: 42
  batch_timeout: 25ms
`)
	cfg, err := Load(path, noEnv, Overrides{})
	if err != nil {
		t.Fatalf("legacy batch_timeout should load: %v", err)
	}
	if cfg.Producer.BatchSize != 42 {
		t.Fatalf("producer.batch_size = %d, want 42", cfg.Producer.BatchSize)
	}
}

func TestUnknownProducerFieldStillRejected(t *testing.T) {
	path := writeTempConfig(t, `
producer:
  batch_size: 42
  batch_timeot: 25ms
`)
	_, err := Load(path, noEnv, Overrides{})
	if err == nil {
		t.Fatal("expected error for unknown producer field")
	}
	if !strings.Contains(err.Error(), "batch_timeot") {
		t.Fatalf("error should mention unknown producer field, got: %v", err)
	}
}

func TestUnknownYAMLFieldRejected(t *testing.T) {
	path := writeTempConfig(t, `
broker:
  unknown_field: 1
`)
	_, err := Load(path, noEnv, Overrides{})
	if err == nil {
		t.Fatal("expected error for unknown YAML field")
	}
	if !strings.Contains(err.Error(), "unknown_field") {
		t.Fatalf("error should mention unknown field, got: %v", err)
	}
}

func TestInvalidYAMLDurationRejected(t *testing.T) {
	path := writeTempConfig(t, `
storage:
  flush_interval: 100
`)
	_, err := Load(path, noEnv, Overrides{})
	if err == nil {
		t.Fatal("expected error for duration without unit")
	}
}

func TestEnvOverridesFileAndFlagsOverrideEnv(t *testing.T) {
	path := writeTempConfig(t, `
broker:
  host: 10.0.0.1
  port: 19092
log:
  level: warn
`)
	env := map[string]string{
		"GOMQ_BROKER_HOST":              "10.0.0.2",
		"GOMQ_BROKER_PORT":              "19093",
		"GOMQ_STORAGE_SYNC_POLICY":      "sync",
		"GOMQ_CONSUMER_SESSION_TIMEOUT": "45s",
		"GOMQ_METRICS_ENABLED":          "false",
		"GOMQ_LOG_LEVEL":                "debug",
	}
	lookup := func(key string) (string, bool) { v, ok := env[key]; return v, ok }

	cfg, err := Load(path, lookup, Overrides{})
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Broker.Host != "10.0.0.2" || cfg.Broker.Port != 19093 {
		t.Errorf("env should override file: host=%q port=%d", cfg.Broker.Host, cfg.Broker.Port)
	}
	if cfg.Storage.SyncPolicy != "sync" || cfg.Consumer.SessionTimeout.Std() != 45*time.Second {
		t.Errorf("env overrides not applied: sync=%q session=%s", cfg.Storage.SyncPolicy, cfg.Consumer.SessionTimeout)
	}
	if cfg.Metrics.Enabled {
		t.Error("GOMQ_METRICS_ENABLED=false not applied")
	}
	if cfg.Log.Level != "debug" {
		t.Errorf("log.level = %q, want debug from env", cfg.Log.Level)
	}

	hostFlag := "127.0.0.9"
	portFlag := 29092
	cfg, err = Load(path, lookup, Overrides{Host: &hostFlag, Port: &portFlag})
	if err != nil {
		t.Fatalf("load with flags: %v", err)
	}
	if cfg.Broker.Host != "127.0.0.9" || cfg.Broker.Port != 29092 {
		t.Errorf("flags should override env: host=%q port=%d", cfg.Broker.Host, cfg.Broker.Port)
	}
}

func TestInvalidEnvValueRejected(t *testing.T) {
	cases := []struct {
		name string
		key  string
		val  string
	}{
		{"port", "GOMQ_BROKER_PORT", "abc"},
		{"bool", "GOMQ_METRICS_ENABLED", "maybe"},
		{"duration", "GOMQ_RETRY_MAX_BACKOFF", "30"},
		{"size", "GOMQ_BROKER_MAX_MESSAGE_SIZE", "1.5MB"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lookup := func(key string) (string, bool) {
				if key == tc.key {
					return tc.val, true
				}
				return "", false
			}
			_, err := Load("", lookup, Overrides{})
			if err == nil {
				t.Fatalf("expected error for %s=%q", tc.key, tc.val)
			}
			if !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("error should mention %s, got: %v", tc.key, err)
			}
		})
	}
}

func TestMissingConfigFileRejected(t *testing.T) {
	_, err := Load(filepath.Join(t.TempDir(), "missing.yaml"), noEnv, Overrides{})
	if err == nil {
		t.Fatal("expected error for missing config file")
	}
	if !strings.Contains(err.Error(), "read config file") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestValidateInvalidConfigs(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*Config)
		wantSub string
	}{
		{"broker id zero", func(c *Config) { c.Broker.ID = 0 }, "broker.id"},
		{"empty host", func(c *Config) { c.Broker.Host = " " }, "broker.host"},
		{"port zero", func(c *Config) { c.Broker.Port = 0 }, "broker.port"},
		{"port too large", func(c *Config) { c.Broker.Port = 70000 }, "broker.port"},
		{"http port zero", func(c *Config) { c.Broker.HTTPPort = 0 }, "broker.http_port"},
		{"http port conflicts with port", func(c *Config) { c.Broker.HTTPPort = c.Broker.Port }, "broker.http_port"},
		{"empty data dir", func(c *Config) { c.Broker.DataDir = "" }, "broker.data_dir"},
		{"max connections zero", func(c *Config) { c.Broker.MaxConnections = 0 }, "broker.max_connections"},
		{"max message size too small", func(c *Config) { c.Broker.MaxMessageSize = 100 }, "broker.max_message_size"},
		{"segment too small", func(c *Config) { c.Storage.SegmentSize = c.Broker.MaxMessageSize }, "storage.segment_size"},
		{"index interval too small", func(c *Config) { c.Storage.IndexInterval = 1 }, "storage.index_interval"},
		{"index interval exceeds segment", func(c *Config) { c.Storage.SegmentSize = 1 << 20; c.Storage.IndexInterval = 2 << 20 }, "storage.index_interval"},
		{"flush interval zero", func(c *Config) { c.Storage.FlushInterval = 0 }, "storage.flush_interval"},
		{"sync policy async rejected", func(c *Config) { c.Storage.SyncPolicy = "async" }, "not supported in v1.0"},
		{"sync policy unknown", func(c *Config) { c.Storage.SyncPolicy = "fast" }, "storage.sync_policy"},
		{"producer batch size zero", func(c *Config) { c.Producer.BatchSize = 0 }, "producer.batch_size"},
		{"max poll records zero", func(c *Config) { c.Consumer.MaxPollRecords = 0 }, "consumer.max_poll_records"},
		{"session timeout zero", func(c *Config) { c.Consumer.SessionTimeout = 0 }, "consumer.session_timeout"},
		{"visibility timeout zero", func(c *Config) { c.Consumer.VisibilityTimeout = 0 }, "consumer.visibility_timeout"},
		{"max inflight zero", func(c *Config) { c.Consumer.MaxInflight = 0 }, "consumer.max_inflight"},
		{"retry max retries negative", func(c *Config) { c.Retry.MaxRetries = -1 }, "retry.max_retries"},
		{"initial backoff zero", func(c *Config) { c.Retry.InitialBackoff = 0 }, "retry.initial_backoff"},
		{"max backoff below initial", func(c *Config) { c.Retry.MaxBackoff = Duration(time.Millisecond) }, "retry.max_backoff"},
		{"metrics port zero", func(c *Config) { c.Metrics.Port = 0 }, "metrics.port"},
		{"metrics port conflicts with broker port", func(c *Config) { c.Metrics.Port = c.Broker.Port }, "metrics.port"},
		{"metrics port conflicts with http port", func(c *Config) { c.Metrics.Port = c.Broker.HTTPPort }, "metrics.port"},
		{"log level invalid", func(c *Config) { c.Log.Level = "trace" }, "log.level"},
		{"log format invalid", func(c *Config) { c.Log.Format = "xml" }, "log.format"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Defaults()
			tc.mutate(&cfg)
			err := cfg.Validate()
			if err == nil {
				t.Fatal("expected validation error")
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("error should contain %q, got: %v", tc.wantSub, err)
			}
		})
	}
}

func TestValidateAggregatesMultipleProblems(t *testing.T) {
	cfg := Defaults()
	cfg.Broker.Port = 0
	cfg.Log.Level = "trace"
	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error")
	}
	msg := err.Error()
	if !strings.Contains(msg, "broker.port") || !strings.Contains(msg, "log.level") {
		t.Fatalf("expected both problems in error, got: %v", msg)
	}
}

func TestDurationYAMLFormats(t *testing.T) {
	path := writeTempConfig(t, `
storage:
  flush_interval: 1m30s
consumer:
  session_timeout: 500ms
`)
	cfg, err := Load(path, noEnv, Overrides{})
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Storage.FlushInterval.Std() != 90*time.Second {
		t.Errorf("flush_interval = %s, want 1m30s", cfg.Storage.FlushInterval)
	}
	if cfg.Consumer.SessionTimeout.Std() != 500*time.Millisecond {
		t.Errorf("session_timeout = %s, want 500ms", cfg.Consumer.SessionTimeout)
	}
}

func writeTempConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "gomq.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}
