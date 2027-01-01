// Package config loads and validates GoMQ broker configuration.
//
// Precedence (lowest to highest): built-in defaults < YAML file < environment variables < startup flags.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is the complete GoMQ configuration.
type Config struct {
	Broker   BrokerConfig   `yaml:"broker"`
	Storage  StorageConfig  `yaml:"storage"`
	Producer ProducerConfig `yaml:"producer"`
	Consumer ConsumerConfig `yaml:"consumer"`
	Retry    RetryConfig    `yaml:"retry"`
	Metrics  MetricsConfig  `yaml:"metrics"`
	Log      LogConfig      `yaml:"log"`
}

type BrokerConfig struct {
	ID             uint32 `yaml:"id"`
	Host           string `yaml:"host"`
	Port           int    `yaml:"port"`
	HTTPPort       int    `yaml:"http_port"`
	DataDir        string `yaml:"data_dir"`
	MaxConnections int    `yaml:"max_connections"`
	MaxMessageSize int64  `yaml:"max_message_size"`
}

type StorageConfig struct {
	SegmentSize   int64    `yaml:"segment_size"`
	IndexInterval int64    `yaml:"index_interval"`
	FlushInterval Duration `yaml:"flush_interval"`
	SyncPolicy    string   `yaml:"sync_policy"`
}

type ProducerConfig struct {
	BatchSize int `yaml:"batch_size"`
}

// UnmarshalYAML accepts the removed legacy producer.batch_timeout key so
// existing configuration files keep loading; the value was never wired into
// the storage writer and is ignored. Unknown producer keys are still rejected
// even though this type has a custom unmarshaler.
func (p *ProducerConfig) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind == yaml.AliasNode && value.Alias != nil {
		return p.UnmarshalYAML(value.Alias)
	}
	if value.Kind == yaml.ScalarNode && value.Tag == "!!null" {
		return nil
	}
	if value.Kind != yaml.MappingNode {
		return fmt.Errorf("producer: expected mapping, got kind %d", value.Kind)
	}
	for i := 0; i+1 < len(value.Content); i += 2 {
		key := value.Content[i].Value
		val := value.Content[i+1]
		switch key {
		case "batch_size":
			var n int
			if err := val.Decode(&n); err != nil {
				return err
			}
			p.BatchSize = n
		case "batch_timeout":
			// Legacy no-op field: validate syntax by decoding, then discard.
			var d Duration
			if err := val.Decode(&d); err != nil {
				return err
			}
		default:
			return fmt.Errorf("field %s not found in type config.ProducerConfig", key)
		}
	}
	return nil
}

type ConsumerConfig struct {
	MaxPollRecords    int      `yaml:"max_poll_records"`
	SessionTimeout    Duration `yaml:"session_timeout"`
	VisibilityTimeout Duration `yaml:"visibility_timeout"`
	MaxInflight       int      `yaml:"max_inflight"`
}

type RetryConfig struct {
	MaxRetries     int      `yaml:"max_retries"`
	InitialBackoff Duration `yaml:"initial_backoff"`
	MaxBackoff     Duration `yaml:"max_backoff"`
}

type MetricsConfig struct {
	Enabled bool `yaml:"enabled"`
	Port    int  `yaml:"port"`
}

type LogConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

// Defaults returns the built-in default configuration.
func Defaults() Config {
	return Config{
		Broker: BrokerConfig{
			ID:             1,
			Host:           "127.0.0.1",
			Port:           9092,
			HTTPPort:       8080,
			DataDir:        "./data",
			MaxConnections: 1000,
			MaxMessageSize: 1048576,
		},
		Storage: StorageConfig{
			SegmentSize:   67108864,
			IndexInterval: 4096,
			FlushInterval: Duration(2 * time.Millisecond),
			SyncPolicy:    "batch",
		},
		Producer: ProducerConfig{
			BatchSize: 100,
		},
		Consumer: ConsumerConfig{
			MaxPollRecords:    100,
			SessionTimeout:    Duration(30 * time.Second),
			VisibilityTimeout: Duration(30 * time.Second),
			MaxInflight:       100,
		},
		Retry: RetryConfig{
			MaxRetries:     3,
			InitialBackoff: Duration(time.Second),
			MaxBackoff:     Duration(30 * time.Second),
		},
		Metrics: MetricsConfig{
			Enabled: true,
			Port:    9090,
		},
		Log: LogConfig{
			Level:  "info",
			Format: "text",
		},
	}
}

// Overrides carries values supplied by startup flags.
type Overrides struct {
	Host       *string
	Port       *int
	HTTPPort   *int
	DataDir    *string
	SyncPolicy *string
	LogLevel   *string
}

// Apply applies non-nil overrides to cfg.
func (o Overrides) Apply(cfg *Config) {
	if o.Host != nil {
		cfg.Broker.Host = *o.Host
	}
	if o.Port != nil {
		cfg.Broker.Port = *o.Port
	}
	if o.HTTPPort != nil {
		cfg.Broker.HTTPPort = *o.HTTPPort
	}
	if o.DataDir != nil {
		cfg.Broker.DataDir = *o.DataDir
	}
	if o.SyncPolicy != nil {
		cfg.Storage.SyncPolicy = *o.SyncPolicy
	}
	if o.LogLevel != nil {
		cfg.Log.Level = *o.LogLevel
	}
}

// Load builds a validated configuration.
//
// path may be empty to skip the YAML file. lookup may be nil to use os.LookupEnv.
func Load(path string, lookup func(string) (string, bool), overrides Overrides) (*Config, error) {
	cfg := Defaults()
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read config file %q: %w", path, err)
		}
		decoder := yaml.NewDecoder(bytes.NewReader(data))
		decoder.KnownFields(true)
		if err := decoder.Decode(&cfg); err != nil && !errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("parse config file %q: %w", path, err)
		}
	}
	if lookup == nil {
		lookup = os.LookupEnv
	}
	if err := applyEnv(&cfg, lookup); err != nil {
		return nil, err
	}
	overrides.Apply(&cfg)
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// Validate checks configuration invariants and reports all violations at once.
func (c *Config) Validate() error {
	var problems []string
	add := func(format string, args ...any) {
		problems = append(problems, fmt.Sprintf(format, args...))
	}

	if c.Broker.ID == 0 {
		add("broker.id: must be greater than 0")
	}
	if strings.TrimSpace(c.Broker.Host) == "" {
		add("broker.host: must not be empty")
	} else if strings.ContainsAny(c.Broker.Host, " \t\r\n") {
		add("broker.host: must not contain whitespace (got %q)", c.Broker.Host)
	} else if net.ParseIP(c.Broker.Host) == nil && strings.Contains(c.Broker.Host, ":") {
		add("broker.host: invalid host %q", c.Broker.Host)
	}
	if c.Broker.Port < 1 || c.Broker.Port > 65535 {
		add("broker.port: must be between 1 and 65535 (got %d)", c.Broker.Port)
	}
	if c.Broker.HTTPPort < 1 || c.Broker.HTTPPort > 65535 {
		add("broker.http_port: must be between 1 and 65535 (got %d)", c.Broker.HTTPPort)
	}
	if c.Broker.Port == c.Broker.HTTPPort {
		add("broker.http_port: must differ from broker.port (%d)", c.Broker.Port)
	}
	if strings.TrimSpace(c.Broker.DataDir) == "" {
		add("broker.data_dir: must not be empty")
	}
	if c.Broker.MaxConnections < 1 || c.Broker.MaxConnections > 1_000_000 {
		add("broker.max_connections: must be between 1 and 1000000 (got %d)", c.Broker.MaxConnections)
	}
	if c.Broker.MaxMessageSize < 1024 || c.Broker.MaxMessageSize > 268435456 {
		add("broker.max_message_size: must be between 1024 and 268435456 bytes (got %d)", c.Broker.MaxMessageSize)
	}

	minSegment := c.Broker.MaxMessageSize + 4096
	if c.Storage.SegmentSize < minSegment {
		add("storage.segment_size: must be at least broker.max_message_size + 4096 (%d, got %d)", minSegment, c.Storage.SegmentSize)
	}
	if c.Storage.SegmentSize > 1<<34 {
		add("storage.segment_size: must not exceed 16 GiB (got %d)", c.Storage.SegmentSize)
	}
	if c.Storage.IndexInterval < 128 {
		add("storage.index_interval: must be at least 128 bytes (got %d)", c.Storage.IndexInterval)
	}
	if c.Storage.IndexInterval > c.Storage.SegmentSize {
		add("storage.index_interval: must not exceed storage.segment_size (%d > %d)", c.Storage.IndexInterval, c.Storage.SegmentSize)
	}
	if c.Storage.FlushInterval.Std() <= 0 {
		add("storage.flush_interval: must be greater than 0 (got %s)", c.Storage.FlushInterval)
	}
	switch c.Storage.SyncPolicy {
	case "sync", "batch":
	case "async":
		add("storage.sync_policy: \"async\" is reserved for a future version and not supported in v1.0 (use \"sync\" or \"batch\")")
	default:
		add("storage.sync_policy: must be \"sync\" or \"batch\" (got %q)", c.Storage.SyncPolicy)
	}

	if c.Producer.BatchSize < 1 || c.Producer.BatchSize > 10000 {
		add("producer.batch_size: must be between 1 and 10000 (got %d)", c.Producer.BatchSize)
	}

	if c.Consumer.MaxPollRecords < 1 || c.Consumer.MaxPollRecords > 10000 {
		add("consumer.max_poll_records: must be between 1 and 10000 (got %d)", c.Consumer.MaxPollRecords)
	}
	if c.Consumer.SessionTimeout.Std() <= 0 {
		add("consumer.session_timeout: must be greater than 0 (got %s)", c.Consumer.SessionTimeout)
	}
	if c.Consumer.VisibilityTimeout.Std() <= 0 {
		add("consumer.visibility_timeout: must be greater than 0 (got %s)", c.Consumer.VisibilityTimeout)
	}
	if c.Consumer.MaxInflight < 1 || c.Consumer.MaxInflight > 100000 {
		add("consumer.max_inflight: must be between 1 and 100000 (got %d)", c.Consumer.MaxInflight)
	}

	if c.Retry.MaxRetries < 0 || c.Retry.MaxRetries > 100 {
		add("retry.max_retries: must be between 0 and 100 (got %d)", c.Retry.MaxRetries)
	}
	if c.Retry.InitialBackoff.Std() <= 0 {
		add("retry.initial_backoff: must be greater than 0 (got %s)", c.Retry.InitialBackoff)
	}
	if c.Retry.MaxBackoff.Std() < c.Retry.InitialBackoff.Std() {
		add("retry.max_backoff: must be greater than or equal to retry.initial_backoff (%s < %s)", c.Retry.MaxBackoff, c.Retry.InitialBackoff)
	}

	if c.Metrics.Enabled {
		if c.Metrics.Port < 1 || c.Metrics.Port > 65535 {
			add("metrics.port: must be between 1 and 65535 (got %d)", c.Metrics.Port)
		}
		if c.Metrics.Port == c.Broker.Port {
			add("metrics.port: must differ from broker.port (%d)", c.Broker.Port)
		}
		if c.Metrics.Port == c.Broker.HTTPPort {
			add("metrics.port: must differ from broker.http_port (%d)", c.Broker.HTTPPort)
		}
	}

	switch strings.ToLower(c.Log.Level) {
	case "debug", "info", "warn", "error":
	default:
		add("log.level: must be one of debug, info, warn, error (got %q)", c.Log.Level)
	}
	switch strings.ToLower(c.Log.Format) {
	case "text", "json":
	default:
		add("log.format: must be \"text\" or \"json\" (got %q)", c.Log.Format)
	}

	if len(problems) > 0 {
		return errors.New("invalid config:\n  - " + strings.Join(problems, "\n  - "))
	}
	return nil
}

// Environment variable names. Prefix: GOMQ_.
const (
	envBrokerID             = "GOMQ_BROKER_ID"
	envBrokerHost           = "GOMQ_BROKER_HOST"
	envBrokerPort           = "GOMQ_BROKER_PORT"
	envBrokerHTTPPort       = "GOMQ_BROKER_HTTP_PORT"
	envBrokerDataDir        = "GOMQ_BROKER_DATA_DIR"
	envBrokerMaxConnections = "GOMQ_BROKER_MAX_CONNECTIONS"
	envBrokerMaxMessageSize = "GOMQ_BROKER_MAX_MESSAGE_SIZE"

	envStorageSegmentSize   = "GOMQ_STORAGE_SEGMENT_SIZE"
	envStorageIndexInterval = "GOMQ_STORAGE_INDEX_INTERVAL"
	envStorageFlushInterval = "GOMQ_STORAGE_FLUSH_INTERVAL"
	envStorageSyncPolicy    = "GOMQ_STORAGE_SYNC_POLICY"

	envProducerBatchSize = "GOMQ_PRODUCER_BATCH_SIZE"

	envConsumerMaxPollRecords    = "GOMQ_CONSUMER_MAX_POLL_RECORDS"
	envConsumerSessionTimeout    = "GOMQ_CONSUMER_SESSION_TIMEOUT"
	envConsumerVisibilityTimeout = "GOMQ_CONSUMER_VISIBILITY_TIMEOUT"
	envConsumerMaxInflight       = "GOMQ_CONSUMER_MAX_INFLIGHT"

	envRetryMaxRetries     = "GOMQ_RETRY_MAX_RETRIES"
	envRetryInitialBackoff = "GOMQ_RETRY_INITIAL_BACKOFF"
	envRetryMaxBackoff     = "GOMQ_RETRY_MAX_BACKOFF"

	envMetricsEnabled = "GOMQ_METRICS_ENABLED"
	envMetricsPort    = "GOMQ_METRICS_PORT"

	envLogLevel  = "GOMQ_LOG_LEVEL"
	envLogFormat = "GOMQ_LOG_FORMAT"
)

func applyEnv(c *Config, lookup func(string) (string, bool)) error {
	var err error
	set := func(name string, fn func(string) error) {
		if err != nil {
			return
		}
		raw, ok := lookup(name)
		if !ok {
			return
		}
		if e := fn(raw); e != nil {
			err = fmt.Errorf("env %s: %w", name, e)
		}
	}

	set(envBrokerID, func(v string) (e error) { c.Broker.ID, e = parseUint32(v); return })
	set(envBrokerHost, func(v string) error { c.Broker.Host = v; return nil })
	set(envBrokerPort, func(v string) (e error) { c.Broker.Port, e = parsePort(v); return })
	set(envBrokerHTTPPort, func(v string) (e error) { c.Broker.HTTPPort, e = parsePort(v); return })
	set(envBrokerDataDir, func(v string) error { c.Broker.DataDir = v; return nil })
	set(envBrokerMaxConnections, func(v string) (e error) { c.Broker.MaxConnections, e = parseInt(v); return })
	set(envBrokerMaxMessageSize, func(v string) (e error) { c.Broker.MaxMessageSize, e = parseInt64(v); return })

	set(envStorageSegmentSize, func(v string) (e error) { c.Storage.SegmentSize, e = parseInt64(v); return })
	set(envStorageIndexInterval, func(v string) (e error) { c.Storage.IndexInterval, e = parseInt64(v); return })
	set(envStorageFlushInterval, func(v string) (e error) { c.Storage.FlushInterval, e = parseDuration(v); return })
	set(envStorageSyncPolicy, func(v string) error { c.Storage.SyncPolicy = strings.TrimSpace(v); return nil })

	set(envProducerBatchSize, func(v string) (e error) { c.Producer.BatchSize, e = parseInt(v); return })

	set(envConsumerMaxPollRecords, func(v string) (e error) { c.Consumer.MaxPollRecords, e = parseInt(v); return })
	set(envConsumerSessionTimeout, func(v string) (e error) { c.Consumer.SessionTimeout, e = parseDuration(v); return })
	set(envConsumerVisibilityTimeout, func(v string) (e error) { c.Consumer.VisibilityTimeout, e = parseDuration(v); return })
	set(envConsumerMaxInflight, func(v string) (e error) { c.Consumer.MaxInflight, e = parseInt(v); return })

	set(envRetryMaxRetries, func(v string) (e error) { c.Retry.MaxRetries, e = parseInt(v); return })
	set(envRetryInitialBackoff, func(v string) (e error) { c.Retry.InitialBackoff, e = parseDuration(v); return })
	set(envRetryMaxBackoff, func(v string) (e error) { c.Retry.MaxBackoff, e = parseDuration(v); return })

	set(envMetricsEnabled, func(v string) (e error) { c.Metrics.Enabled, e = parseBool(v); return })
	set(envMetricsPort, func(v string) (e error) { c.Metrics.Port, e = parsePort(v); return })

	set(envLogLevel, func(v string) error { c.Log.Level = strings.ToLower(strings.TrimSpace(v)); return nil })
	set(envLogFormat, func(v string) error { c.Log.Format = strings.ToLower(strings.TrimSpace(v)); return nil })

	return err
}

func parsePort(v string) (int, error) {
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		return 0, fmt.Errorf("invalid port %q", v)
	}
	return n, nil
}

func parseInt(v string) (int, error) {
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		return 0, fmt.Errorf("invalid integer %q", v)
	}
	return n, nil
}

func parseInt64(v string) (int64, error) {
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid integer %q", v)
	}
	return n, nil
}

func parseUint32(v string) (uint32, error) {
	n, err := strconv.ParseUint(strings.TrimSpace(v), 10, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid unsigned integer %q", v)
	}
	return uint32(n), nil
}

func parseBool(v string) (bool, error) {
	b, err := strconv.ParseBool(strings.TrimSpace(v))
	if err != nil {
		return false, fmt.Errorf("invalid boolean %q", v)
	}
	return b, nil
}

func parseDuration(v string) (Duration, error) {
	d, err := time.ParseDuration(strings.TrimSpace(v))
	if err != nil {
		return 0, fmt.Errorf("invalid duration %q", v)
	}
	return Duration(d), nil
}
