package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestApplyIdentityFallback_VenueFallsBackToName(t *testing.T) {
	cfg := &Config{Name: "hyperliquid"}
	applyIdentityFallback(cfg)
	if cfg.Venue != "hyperliquid" {
		t.Errorf("Venue: got %q want %q (fallback to Name)", cfg.Venue, "hyperliquid")
	}
}

func TestApplyIdentityFallback_ExplicitVenueLeftUntouched(t *testing.T) {
	cfg := &Config{Name: "hyperliquid", Venue: "custom-venue"}
	applyIdentityFallback(cfg)
	if cfg.Venue != "custom-venue" {
		t.Errorf("Venue: got %q want unchanged %q", cfg.Venue, "custom-venue")
	}
}

func TestApplyIdentityFallback_NameFallsBackToCwdBasename(t *testing.T) {
	cfg := &Config{}
	applyIdentityFallback(cfg)

	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd: %v", err)
	}
	want := filepath.Base(wd)
	if cfg.Name != want {
		t.Errorf("Name: got %q want %q (cwd basename — matches cmd.Dir=svc.Dir in production)", cfg.Name, want)
	}
	if cfg.Venue != cfg.Name {
		t.Errorf("Venue should also fall back once Name is filled: got %q want %q", cfg.Venue, cfg.Name)
	}
}

func TestLoadConfig_DefaultsPopulateName(t *testing.T) {
	cfg, err := loadConfig("/nonexistent/path/config.yml")
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	if cfg.Name != "hyperliquid" {
		t.Errorf("Name: got %q want %q", cfg.Name, "hyperliquid")
	}
	if cfg.Venue != "hyperliquid" {
		t.Errorf("Venue: got %q want %q", cfg.Venue, "hyperliquid")
	}
}
