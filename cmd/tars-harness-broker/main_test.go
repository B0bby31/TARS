package main

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/b0bby31/tars/internal/broker"
	"github.com/b0bby31/tars/internal/harness"
)

func TestLoadConfig(t *testing.T) {
	if _, err := loadConfig(func(string) string { return "" }); err == nil {
		t.Fatal("expected error when TARS_BROKER_TOKEN is missing")
	}

	cfg, err := loadConfig(func(k string) string {
		if k == "TARS_BROKER_TOKEN" {
			return "secret-token"
		}
		return ""
	})
	if err != nil {
		t.Fatalf("loadConfig defaults: %v", err)
	}
	if cfg.ListenAddr != ":8083" ||
		cfg.SettingsFile != harness.DefaultSettingsFile ||
		cfg.AgyBin != harness.DefaultAgyBin ||
		cfg.ClaudeBin != harness.DefaultClaudeBin ||
		cfg.ClaudeCLI != defaultClaudeCLI ||
		cfg.LoginTTL != 600*time.Second ||
		cfg.LogLevel != slog.LevelInfo {
		t.Fatalf("unexpected default config: %+v", cfg)
	}

	cfg, err = loadConfig(func(k string) string {
		switch k {
		case "TARS_BROKER_TOKEN":
			return "secret-token"
		case "TARS_BROKER_LISTEN_ADDR":
			return "127.0.0.1:9090"
		case "TARS_LOG_LEVEL":
			return "debug"
		case "TARS_BROKER_LOGIN_TTL_SECONDS":
			return "120"
		}
		return ""
	})
	if err != nil {
		t.Fatalf("loadConfig custom: %v", err)
	}
	if cfg.ListenAddr != "127.0.0.1:9090" || cfg.LogLevel != slog.LevelDebug || cfg.LoginTTL != 120*time.Second {
		t.Fatalf("unexpected custom config: %+v", cfg)
	}

	for _, bad := range []string{"0", "-5", "abc"} {
		_, err := loadConfig(func(k string) string {
			switch k {
			case "TARS_BROKER_TOKEN":
				return "secret-token"
			case "TARS_BROKER_LOGIN_TTL_SECONDS":
				return bad
			}
			return ""
		})
		if err == nil {
			t.Fatalf("expected error for invalid TTL %q", bad)
		}
	}
}

func TestBrokerServerHealthzAndAuth(t *testing.T) {
	cfg, err := loadConfig(func(k string) string {
		if k == "TARS_BROKER_TOKEN" {
			return "tok-123"
		}
		return ""
	})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := newBrokerServer(cfg, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, broker.PathHealthz, nil))
	if rec.Code != http.StatusNoContent {
		t.Fatalf("/healthz = %d, want 204", rec.Code)
	}

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, broker.PathValidate, nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated /internal/validate = %d, want 401", rec.Code)
	}
}
