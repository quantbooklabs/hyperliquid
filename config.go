package main

import (
	"crypto/ecdsa"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"

	"github.com/ethereum/go-ethereum/common"
	geth "github.com/ethereum/go-ethereum/crypto"
)

// SymbolConfig maps a Hyperliquid coin name to the Quantbook protocol symbol.
type SymbolConfig struct {
	Coin   string `yaml:"coin"`   // HL API coin, e.g. "BTC"
	Symbol string `yaml:"symbol"` // Quantbook topic symbol, e.g. "BTC-USDC"
}

// AccountConfig holds credentials for one HL account.
type AccountConfig struct {
	AccountID      string `yaml:"account_id,omitempty"`
	AccountAddress string `yaml:"account_address,omitempty"`
	PrivateKeyHex  string `yaml:"private_key_hex,omitempty"`
}

// Config drives the hyperliquid service.
type Config struct {
	HLWSURL   string `yaml:"hl_ws_url"`
	HLRestURL string `yaml:"hl_rest_url"`
	// Name is this service's globally-unique identity — must match its
	// services/<name> directory name. Sent as X-Service-Name on the GET /ws
	// dial. Falls back to the process's working-directory basename when
	// absent (see loadConfig) — the supervisor always launches connectors
	// with that directory as cwd, so this is non-breaking for a config.yml
	// that predates this field.
	Name string `yaml:"name,omitempty"`
	// Venue is optional and falls back to Name when empty — set it
	// explicitly only when it must differ from the service's own identity.
	Venue       string         `yaml:"venue,omitempty"`
	Symbols     []SymbolConfig `yaml:"symbols"`
	SlippagePct float64        `yaml:"slippage_pct"`
	QuantbookWSURL  string         `yaml:"quantbook_ws_url"`
	// QuantbookAPIKey authenticates the GET /ws dial when the Quantbook server has
	// MASTER_PASSWORD set. Generate one via the Explorer "API Keys" panel.
	// Overridden by the QUANTBOOK_API_KEY env var if set.
	QuantbookAPIKey     string `yaml:"quantbook_api_key,omitempty"`
	ReconnectBaseMs int    `yaml:"reconnect_base_ms"`
	ReconnectMaxMs  int    `yaml:"reconnect_max_ms"`

	// Accounts lists per-account credentials.
	// When set, the top-level PrivateKeyHex/AccountAddress fields are ignored.
	Accounts []AccountConfig `yaml:"accounts,omitempty"`

	// Single-account shorthand — used when Accounts is empty.
	// PrivateKeyHex is overridden by HL_PRIVATE_KEY env if set.
	PrivateKeyHex  string `yaml:"private_key_hex,omitempty"`
	AccountAddress string `yaml:"account_address,omitempty"`

	// AccountTTLSeconds overrides, for this service only, how long durable
	// account snapshots are kept. 0 (the default) uses the Quantbook server's
	// account_ttl_seconds. Account snapshots are written on the periodic
	// durable tick only — see publishAccount.
	AccountTTLSeconds int `yaml:"account_ttl_seconds,omitempty"`

	// AutoStart controls whether the supervisor brings this service back up
	// on Quantbook server boot when its last desired state was "running".
	// Defaults to true; set false to opt out.
	AutoStart bool `yaml:"auto_start"`
}

// resolvedAccounts returns the effective account list. When Accounts is set it
// is returned as-is. Otherwise the top-level fields are wrapped in a single account.
func (cfg *Config) resolvedAccounts() []AccountConfig {
	if len(cfg.Accounts) > 0 {
		return cfg.Accounts
	}
	return []AccountConfig{{
		AccountAddress: cfg.AccountAddress,
		PrivateKeyHex:  cfg.PrivateKeyHex,
	}}
}

const defaultConfigPath = "services/hyperliquid/config.yml"

func defaults() *Config {
	return &Config{
		HLWSURL:           "wss://api.hyperliquid-testnet.xyz/ws",
		HLRestURL:         "https://api.hyperliquid-testnet.xyz",
		Name:              "hyperliquid",
		Symbols:           []SymbolConfig{{Coin: "BTC", Symbol: "BTC-USDC"}},
		SlippagePct:       3.0,
		QuantbookWSURL:        "ws://localhost:8080/ws",
		ReconnectBaseMs:   500,
		ReconnectMaxMs:    30000,
			AutoStart:         true,
	}
}

func loadConfig(path string) (*Config, error) {
	cfg := defaults()
	f, err := os.Open(path)
	if err == nil {
		defer f.Close()
		if err := DecodeReader(f, cfg); err != nil {
			return nil, err
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	applyIdentityFallback(cfg)
	// Env overrides file for private key (single-account shorthand only).
	if v := os.Getenv("HL_PRIVATE_KEY"); v != "" {
		cfg.PrivateKeyHex = v
	}
	if v := os.Getenv("QUANTBOOK_API_KEY"); v != "" {
		cfg.QuantbookAPIKey = v
	}
	return cfg, nil
}

// applyIdentityFallback fills in Name/Venue when config.yml (or defaults())
// left them unset. Name never hard-fails on a missing name: — the server-
// side enforcement backstop is ConnectionPolicy rejecting an unknown/over-
// limit dial, not the connector refusing to start.
func applyIdentityFallback(cfg *Config) {
	if cfg.Name == "" {
		if wd, err := os.Getwd(); err == nil {
			cfg.Name = filepath.Base(wd)
		}
		log.Printf("config: no `name:` set; falling back to %q (working directory) — set `name: %s` in config.yml", cfg.Name, cfg.Name)
	}
	if cfg.Venue == "" {
		cfg.Venue = cfg.Name
	}
}

// keyFromHex derives an ECDSA private key and its wallet address from a hex string.
func keyFromHex(hexKey string) (*ecdsa.PrivateKey, common.Address, error) {
	if hexKey == "" {
		return nil, common.Address{}, fmt.Errorf("private key not set")
	}
	pk, err := geth.HexToECDSA(strings.TrimPrefix(hexKey, "0x"))
	if err != nil {
		return nil, common.Address{}, fmt.Errorf("invalid private key: %w", err)
	}
	return pk, geth.PubkeyToAddress(pk.PublicKey), nil
}
