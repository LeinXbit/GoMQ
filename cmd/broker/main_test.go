package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "gomq.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

func cancelAfter(d time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(d, cancel)
	return ctx, cancel
}

func TestRunGracefulShutdown(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "data")
	cfgPath := writeConfig(t, "broker:\n  data_dir: \""+filepath.ToSlash(dataDir)+"\"\nlog:\n  level: debug\n  format: text\n")

	ctx, cancel := cancelAfter(50 * time.Millisecond)
	defer cancel()

	var stdout, stderr bytes.Buffer
	code := run(ctx, []string{"-config", cfgPath}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	out := stdout.String()
	for _, want := range []string{"broker started", "shutdown signal received", "broker stopping", "broker stopped", "gomq-broker exited"} {
		if !strings.Contains(out, want) {
			t.Errorf("stdout missing %q:\n%s", want, out)
		}
	}
	if stderr.Len() != 0 {
		t.Errorf("unexpected stderr: %s", stderr.String())
	}
	if info, err := os.Stat(filepath.Join(dataDir, "meta")); err != nil || !info.IsDir() {
		t.Errorf("metadata dir not created: %v", err)
	}
	if info, err := os.Stat(filepath.Join(dataDir, "consumer_offsets")); err != nil || !info.IsDir() {
		t.Errorf("consumer_offsets dir not created: %v", err)
	}
}

func TestRunInvalidConfigReturns2(t *testing.T) {
	cfgPath := writeConfig(t, "broker:\n  port: 0\n")
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"-config", cfgPath}, &stdout, &stderr)
	if code != 2 {
		t.Fatalf("exit code = %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "broker.port") {
		t.Errorf("stderr should mention broker.port, got: %s", stderr.String())
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout should be empty on config failure: %s", stdout.String())
	}
}

func TestRunUnknownYAMLFieldReturns2(t *testing.T) {
	cfgPath := writeConfig(t, "broker:\n  no_such_field: 1\n")
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"-config", cfgPath}, &stdout, &stderr)
	if code != 2 {
		t.Fatalf("exit code = %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "no_such_field") {
		t.Errorf("stderr should mention unknown field, got: %s", stderr.String())
	}
}

func TestRunMissingConfigFileReturns2(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.yaml")
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"-config", missing}, &stdout, &stderr)
	if code != 2 {
		t.Fatalf("exit code = %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "read config file") {
		t.Errorf("unexpected stderr: %s", stderr.String())
	}
}

func TestRunInvalidFlagReturns2(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"-definitely-not-a-flag"}, &stdout, &stderr)
	if code != 2 {
		t.Fatalf("exit code = %d, want 2", code)
	}
}

func TestRunFlagOverridesConfigFile(t *testing.T) {
	fileDir := filepath.Join(t.TempDir(), "file-data")
	flagDir := filepath.Join(t.TempDir(), "flag-data")
	cfgPath := writeConfig(t, "broker:\n  data_dir: \""+filepath.ToSlash(fileDir)+"\"\n")

	ctx, cancel := cancelAfter(50 * time.Millisecond)
	defer cancel()

	var stdout, stderr bytes.Buffer
	code := run(ctx, []string{"-config", cfgPath, "-data-dir", flagDir}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if info, err := os.Stat(filepath.Join(flagDir, "meta")); err != nil || !info.IsDir() {
		t.Errorf("flag data dir should be used, stat err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(fileDir, "meta")); !os.IsNotExist(err) {
		t.Errorf("file data dir should not be used when -data-dir is set, stat err=%v", err)
	}
}

func TestRunStartFailureReturns1(t *testing.T) {
	blocked := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blocked, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgPath := writeConfig(t, "broker:\n  data_dir: \""+filepath.ToSlash(blocked)+"\"\n")

	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"-config", cfgPath}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1; stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "start failed") {
		t.Errorf("stderr should mention start failure, got: %s", stderr.String())
	}
}
