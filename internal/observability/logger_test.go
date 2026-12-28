package observability

import (
	"bytes"
	"strings"
	"testing"
)

func TestParseLevel(t *testing.T) {
	cases := map[string]string{
		"debug": "DEBUG",
		"INFO":  "INFO",
		" warn": "WARN",
		"error": "ERROR",
	}
	for in, want := range cases {
		lvl, err := ParseLevel(in)
		if err != nil {
			t.Errorf("ParseLevel(%q): %v", in, err)
			continue
		}
		if lvl.String() != want {
			t.Errorf("ParseLevel(%q) = %s, want %s", in, lvl.String(), want)
		}
	}
	if _, err := ParseLevel("trace"); err == nil {
		t.Error("ParseLevel(trace) expected error")
	}
}

func TestNewLoggerFormats(t *testing.T) {
	t.Run("json", func(t *testing.T) {
		var buf bytes.Buffer
		logger, err := NewLogger("info", "json", &buf)
		if err != nil {
			t.Fatalf("NewLogger: %v", err)
		}
		logger.Info("hello", "component", "test")
		out := buf.String()
		if !strings.Contains(out, `"level":"INFO"`) || !strings.Contains(out, `"msg":"hello"`) || !strings.Contains(out, `"component":"test"`) {
			t.Fatalf("unexpected json log output: %s", out)
		}
	})

	t.Run("text", func(t *testing.T) {
		var buf bytes.Buffer
		logger, err := NewLogger("debug", "text", &buf)
		if err != nil {
			t.Fatalf("NewLogger: %v", err)
		}
		logger.Debug("debug message")
		out := buf.String()
		if !strings.Contains(out, "level=DEBUG") || !strings.Contains(out, "msg=\"debug message\"") {
			t.Fatalf("unexpected text log output: %s", out)
		}
	})

	t.Run("level filter", func(t *testing.T) {
		var buf bytes.Buffer
		logger, err := NewLogger("warn", "text", &buf)
		if err != nil {
			t.Fatalf("NewLogger: %v", err)
		}
		logger.Info("should be filtered")
		logger.Warn("should appear")
		out := buf.String()
		if strings.Contains(out, "should be filtered") {
			t.Fatalf("info log should be filtered at warn level: %s", out)
		}
		if !strings.Contains(out, "should appear") {
			t.Fatalf("warn log missing: %s", out)
		}
	})
}

func TestNewLoggerInvalidArguments(t *testing.T) {
	if _, err := NewLogger("trace", "text", nil); err == nil {
		t.Error("expected error for invalid level")
	}
	if _, err := NewLogger("info", "xml", nil); err == nil {
		t.Error("expected error for invalid format")
	}
}
