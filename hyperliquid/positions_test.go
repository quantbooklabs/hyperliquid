package main

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"
)

func TestResolvedAccountID(t *testing.T) {
	if got := resolvedAccountID(AccountConfig{AccountID: "acct-7"}); got != "acct-7" {
		t.Errorf("got %q, want %q", got, "acct-7")
	}
	if got := resolvedAccountID(AccountConfig{}); got != "account-1" {
		t.Errorf("got %q, want default %q", got, "account-1")
	}
}

// TestSpotUSDCFromState uses a response shape captured live from HL's
// testnet spotState push (a real funded account with USDC sitting in spot
// but nothing transferred into perps margin — the scenario that originally
// exposed buildAccountPayload only reading perps and always showing zero
// equity, now sourced live via spotState instead of a REST poll).
func TestSpotUSDCFromState(t *testing.T) {
	ws := WsSpotState{Balances: []WsSpotBalance{
		{Coin: "USDC", Total: "1103.445301"},
		{Coin: "TZERO", Total: "0.0"},
	}}
	if got := spotUSDCFromState(ws); got != 1103.445301 {
		t.Errorf("got %v, want 1103.445301", got)
	}
}

func TestSpotUSDCFromState_NoUSDCEntry(t *testing.T) {
	if got := spotUSDCFromState(WsSpotState{}); got != 0 {
		t.Errorf("got %v, want 0", got)
	}
}

func TestBuildAccountPayload(t *testing.T) {
	cfg := &Config{Venue: "hyperliquid", SlippagePct: 3.0}
	acct := AccountConfig{AccountID: "acct-1", AccountAddress: "0xabc"}
	wd := WsWebData2{
		MarginSummary: WsMarginSummary{AccountValue: "10432.18", TotalMarginUsed: "2104.50"},
		Withdrawable:  "8327.68",
		AssetPositions: []WsAssetPosition{
			{Position: WsPositionData{UnrealizedPnl: "675.0"}},
			{Position: WsPositionData{UnrealizedPnl: "-25.5"}},
		},
	}
	spotUSDC := 1103.44

	p := buildAccountPayload(cfg, acct, "0xabc", wd, spotUSDC, nil, nil)

	if p.AccountID != "acct-1" || p.Venue != "hyperliquid" || p.Wallet != "0xabc" {
		t.Errorf("identity fields: %+v", p)
	}
	if p.SlippagePct != 3.0 {
		t.Errorf("slippage_pct = %v, want 3.0", p.SlippagePct)
	}
	// equity/available_balance combine perps + spot — Hyperliquid's USDC
	// serves as collateral for both, so a wallet's total usable value is the
	// sum, not just the perps side (see fetchSpotUSDC's doc comment).
	if p.Equity != 10432.18+1103.44 {
		t.Errorf("equity = %v, want perps + spot = %v", p.Equity, 10432.18+1103.44)
	}
	if p.AvailableBalance != 8327.68+1103.44 {
		t.Errorf("available_balance = %v, want perps + spot = %v", p.AvailableBalance, 8327.68+1103.44)
	}
	if p.MarginUsed != 2104.50 {
		t.Errorf("margin_used = %v, want 2104.50 (perps only, no spot equivalent)", p.MarginUsed)
	}
	if p.UnrealizedPnL != 649.5 {
		t.Errorf("unrealized_pnl = %v, want 649.5 (sum across positions)", p.UnrealizedPnL)
	}
	if p.Balance != spotUSDC {
		t.Errorf("balance = %v, want spot USDC %v", p.Balance, spotUSDC)
	}
}

func TestBuildAccountPayload_DefaultsAccountID(t *testing.T) {
	cfg := &Config{Venue: "hyperliquid"}
	p := buildAccountPayload(cfg, AccountConfig{}, "", WsWebData2{}, 0, nil, nil)
	if p.AccountID != "account-1" {
		t.Errorf("account_id = %q, want default %q", p.AccountID, "account-1")
	}
}

func TestBuildAccountPayload_ZeroPerpsNonZeroSpot(t *testing.T) {
	// Reproduces the reported symptom: a wallet with real USDC sitting in
	// spot but nothing transferred into perps margin (clearinghouseState
	// genuinely reports accountValue "0.0") must still show non-zero equity.
	cfg := &Config{Venue: "hyperliquid"}
	p := buildAccountPayload(cfg, AccountConfig{}, "0xabc", WsWebData2{
		MarginSummary: WsMarginSummary{AccountValue: "0.0"},
		Withdrawable:  "0.0",
	}, 1103.44, nil, nil)
	if p.Equity != 1103.44 {
		t.Errorf("equity = %v, want 1103.44 (spot balance alone, perps empty)", p.Equity)
	}
}

func TestPublishAccount(t *testing.T) {
	cfg := &Config{Venue: "hyperliquid", Name: "hl-test"}
	acct := AccountConfig{AccountID: "acct-1"}
	send := make(chan *Envelope, 1)

	publishAccount(context.Background(), cfg, acct, "0xabc", WsWebData2{}, 0, nil, nil, false, send)

	select {
	case env := <-send:
		if env.Type != TypeAccount {
			t.Errorf("type = %q, want %q", env.Type, TypeAccount)
		}
		if env.Topic != "account.hyperliquid.acct-1" {
			t.Errorf("topic = %q, want %q", env.Topic, "account.hyperliquid.acct-1")
		}
		var p AccountPayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			t.Fatalf("unmarshal payload: %v", err)
		}
		if p.AccountID != "acct-1" {
			t.Errorf("payload.account_id = %q, want %q", p.AccountID, "acct-1")
		}
	default:
		t.Fatal("expected an envelope on send")
	}
}

func TestPublishAccount_DurableOnlyWhenRequested(t *testing.T) {
	cfg := &Config{Venue: "hyperliquid", AccountTTLSeconds: 2592000}
	acct := AccountConfig{AccountID: "acct-1"}
	send := make(chan *Envelope, 1)

	publishAccount(context.Background(), cfg, acct, "0xabc", WsWebData2{}, 0, nil, nil, false, send)
	if env := <-send; env.Durable || env.TTL != 0 {
		t.Errorf("non-heartbeat publish: durable=%v ttl=%v, want false/0", env.Durable, env.TTL)
	}

	publishAccount(context.Background(), cfg, acct, "0xabc", WsWebData2{}, 0, nil, nil, true, send)
	env := <-send
	if !env.Durable || env.TTL != cfg.AccountTTLSeconds {
		t.Errorf("heartbeat publish: durable=%v ttl=%v, want true/%v", env.Durable, env.TTL, cfg.AccountTTLSeconds)
	}
}

func TestBuildAccountPayload_PositionsOpenOnly(t *testing.T) {
	cfg := &Config{Venue: "hyperliquid", Symbols: []SymbolConfig{{Coin: "BTC", Symbol: "BTC-USDC"}, {Coin: "ETH", Symbol: "ETH-USDC"}}}
	wd := WsWebData2{
		AssetPositions: []WsAssetPosition{
			{Position: WsPositionData{Coin: "BTC", Szi: "1.5", EntryPx: "50000", UnrealizedPnl: "100"}},
			{Position: WsPositionData{Coin: "ETH", Szi: "0"}}, // flat — must be filtered out
		},
	}
	p := buildAccountPayload(cfg, AccountConfig{}, "0xabc", wd, 0, nil, nil)
	if len(p.Positions) != 1 {
		t.Fatalf("len(positions) = %d, want 1 (flat entries filtered)", len(p.Positions))
	}
	if p.Positions[0].Symbol != "BTC-USDC" || p.Positions[0].Side != "long" {
		t.Errorf("positions[0] = %+v, want BTC-USDC long", p.Positions[0])
	}
}

// recvPositionEnvelope reads from send, skipping account envelopes, and
// returns the next position payload — mirrors cmd/aster's
// recvPositionPayload helper.
func recvPositionEnvelope(t *testing.T, send chan *Envelope) PositionPayload {
	t.Helper()
	for {
		select {
		case env := <-send:
			if env.Type == TypeAccount {
				continue
			}
			var p PositionPayload
			json.Unmarshal(env.Payload, &p)
			return p
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for a position envelope")
			return PositionPayload{}
		}
	}
}

// TestRunPositionPublisher_FeeLedgerResetsOnFlatten drives runPositionPublisher
// through open -> partial reduce -> flatten (still-present, size 0) ->
// reopen -> flatten (symbol drops out of the push entirely), asserting the
// real-fee ledger accumulates while open, survives a partial reduce, and
// resets to exactly 0 at each flatten transition — covering both mechanisms
// a symbol can flatten by (see the positionCh case in runPositionPublisher).
func TestRunPositionPublisher_FeeLedgerResetsOnFlatten(t *testing.T) {
	cfg := &Config{Venue: "hyperliquid", Name: "hl-test", Symbols: []SymbolConfig{{Coin: "BTC", Symbol: "BTC-USDC"}}}
	acct := AccountConfig{AccountID: "acct-1"}
	rs := newRouteSet()
	rs.set(RouteConfig{RouteID: "r1", AccountID: "acct-1", Symbol: "BTC-USDC", Venue: "hyperliquid"})

	positionCh := make(chan WsWebData2, 4)
	spotCh := make(chan WsSpotState, 4)
	feeCh := make(chan feeDelta, 4)
	send := make(chan *Envelope, 16)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go runPositionPublisher(ctx, cfg, acct, "0xabc", rs, positionCh, spotCh, feeCh, send, &sync.Map{})

	// Open long size 2 — fresh symbol, ledger starts at 0.
	positionCh <- WsWebData2{AssetPositions: []WsAssetPosition{{Position: WsPositionData{Coin: "BTC", Szi: "2"}}}}
	if p := recvPositionEnvelope(t, send); p.Fee != 0 {
		t.Fatalf("initial open Fee = %v, want 0", p.Fee)
	}

	// A fee lands on the still-open position — should publish immediately.
	feeCh <- feeDelta{symbol: "BTC-USDC", delta: 0.1}
	if p := recvPositionEnvelope(t, send); p.Fee != 0.1 {
		t.Fatalf("after feeCh delta, Fee = %v, want 0.1", p.Fee)
	}

	// Partial reduce (still open) — fee must survive, not reset.
	positionCh <- WsWebData2{AssetPositions: []WsAssetPosition{{Position: WsPositionData{Coin: "BTC", Szi: "1"}}}}
	if p := recvPositionEnvelope(t, send); p.Fee != 0.1 || p.Side != "long" {
		t.Fatalf("after partial reduce, Fee/Side = %v/%q, want 0.1/long", p.Fee, p.Side)
	}

	// Flattens while still present in the push (Szi="0") — ledger resets.
	positionCh <- WsWebData2{AssetPositions: []WsAssetPosition{{Position: WsPositionData{Coin: "BTC", Szi: "0"}}}}
	if p := recvPositionEnvelope(t, send); p.Fee != 0 || p.Side != "flat" {
		t.Fatalf("after flatten (present, size 0), Fee/Side = %v/%q, want 0/flat", p.Fee, p.Side)
	}

	// Reopen — no fee yet since the reset.
	positionCh <- WsWebData2{AssetPositions: []WsAssetPosition{{Position: WsPositionData{Coin: "BTC", Szi: "1"}}}}
	if p := recvPositionEnvelope(t, send); p.Fee != 0 {
		t.Fatalf("after reopen, Fee = %v, want 0", p.Fee)
	}
	feeCh <- feeDelta{symbol: "BTC-USDC", delta: 0.05}
	if p := recvPositionEnvelope(t, send); p.Fee != 0.05 {
		t.Fatalf("after reopen + feeCh delta, Fee = %v, want 0.05", p.Fee)
	}

	// Flattens by disappearing from the push entirely — the other reset path.
	positionCh <- WsWebData2{AssetPositions: nil}
	if p := recvPositionEnvelope(t, send); p.Fee != 0 || p.Side != "flat" {
		t.Fatalf("after flatten (symbol absent), Fee/Side = %v/%q, want 0/flat", p.Fee, p.Side)
	}
}

func TestPublishAccount_BlocksUntilSpaceOrCancel(t *testing.T) {
	cfg := &Config{Venue: "hyperliquid"}
	send := make(chan *Envelope) // unbuffered, no reader

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	done := make(chan struct{})
	go func() {
		publishAccount(ctx, cfg, AccountConfig{}, "", WsWebData2{}, 0, nil, nil, false, send)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("publishAccount should return promptly once ctx is cancelled")
	}
}
