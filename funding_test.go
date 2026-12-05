package main

import (
	"encoding/json"
	"math"
	"testing"
	"time"
)

func TestFundingAmountSign(t *testing.T) {
	// Positive rate: longs pay, shorts receive.
	if got := fundingAmount("long", 2, 100, 0.001); math.Abs(got-(-0.2)) > 1e-12 {
		t.Fatalf("long: %v", got)
	}
	if got := fundingAmount("short", 2, 100, 0.001); math.Abs(got-0.2) > 1e-12 {
		t.Fatalf("short: %v", got)
	}
	// Negative rate flips it.
	if got := fundingAmount("long", 2, 100, -0.001); got <= 0 {
		t.Fatalf("long neg rate: %v", got)
	}
	if got := fundingAmount("flat", 0, 100, 0.001); got != 0 {
		t.Fatalf("flat: %v", got)
	}
}

func TestNextHourlyFunding(t *testing.T) {
	now := time.Date(2026, 1, 1, 10, 30, 15, 0, time.UTC)
	want := time.Date(2026, 1, 1, 11, 0, 0, 0, time.UTC).UnixMilli()
	if got := nextHourlyFunding(now); got != want {
		t.Fatalf("got %d want %d", got, want)
	}
}

func TestApplyFunding(t *testing.T) {
	storeAssetCtx("BTC-PERP-TEST", wsActiveAssetCtx{Ctx: struct {
		Funding  json.Number `json:"funding"`
		OraclePx json.Number `json:"oraclePx"`
	}{Funding: "0.0001", OraclePx: "50000"}})
	p := &PositionPayload{Symbol: "BTC-PERP-TEST", Side: "long", Size: 1}
	applyFunding(p, time.Unix(0, 0).UTC())
	if math.Abs(p.NextFundingAmount-(-5)) > 1e-9 || p.FundingRate != 0.0001 || p.NextFundingTime != 3600000 {
		t.Fatalf("unexpected %+v", p)
	}
}
