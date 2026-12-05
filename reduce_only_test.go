package main

import (
	"context"
	"encoding/json"
	"testing"
)

func TestCheckReduceOnly_RejectsWhenFlat(t *testing.T) {
	m, _ := testHLOrderManager(t)
	m.positions.Store("BTC-USDC", 0.0)

	msg := m.checkReduceOnly(OrderPayload{Symbol: "BTC-USDC", Side: "sell", ReduceOnly: true})
	if msg == "" {
		t.Fatal("expected a rejection message for a flat position")
	}
}

func TestCheckReduceOnly_RejectsWrongSide(t *testing.T) {
	m, _ := testHLOrderManager(t)

	m.positions.Store("BTC-USDC", 5.0) // long
	if msg := m.checkReduceOnly(OrderPayload{Symbol: "BTC-USDC", Side: "buy", ReduceOnly: true}); msg == "" {
		t.Error("expected rejection: a buy while long would increase the position")
	}

	m.positions.Store("BTC-USDC", -5.0) // short
	if msg := m.checkReduceOnly(OrderPayload{Symbol: "BTC-USDC", Side: "sell", ReduceOnly: true}); msg == "" {
		t.Error("expected rejection: a sell while short would increase the position")
	}
}

func TestCheckReduceOnly_AllowsCorrectSide(t *testing.T) {
	m, _ := testHLOrderManager(t)

	m.positions.Store("BTC-USDC", 5.0) // long
	if msg := m.checkReduceOnly(OrderPayload{Symbol: "BTC-USDC", Side: "sell", ReduceOnly: true}); msg != "" {
		t.Errorf("expected no rejection selling to reduce a long position, got %q", msg)
	}

	m.positions.Store("BTC-USDC", -5.0) // short
	if msg := m.checkReduceOnly(OrderPayload{Symbol: "BTC-USDC", Side: "buy", ReduceOnly: true}); msg != "" {
		t.Errorf("expected no rejection buying to reduce a short position, got %q", msg)
	}
}

func TestCheckReduceOnly_AllowsUnknownSymbol(t *testing.T) {
	m, _ := testHLOrderManager(t)

	msg := m.checkReduceOnly(OrderPayload{Symbol: "UNSEEN-USDC", Side: "sell", ReduceOnly: true})
	if msg != "" {
		t.Errorf("expected fail-open (no rejection) for a symbol with no position snapshot yet, got %q", msg)
	}
}

func TestCheckReduceOnly_IgnoresNonReduceOnly(t *testing.T) {
	m, _ := testHLOrderManager(t)
	m.positions.Store("BTC-USDC", 0.0)

	msg := m.checkReduceOnly(OrderPayload{Symbol: "BTC-USDC", Side: "buy", ReduceOnly: false})
	if msg != "" {
		t.Errorf("expected no rejection when reduce_only is false, got %q", msg)
	}
}

func TestHandle_RejectsReduceOnlyWithNoPosition(t *testing.T) {
	m, send := testHLOrderManager(t)
	m.positions.Store("BTC-USDC", 0.0)

	env := hlOrderEnv("order.hyperliquid.r1.BTC-USDC", OrderPayload{
		OrderID: "o1", Symbol: "BTC-USDC", Side: "sell", Qty: 1, Price: 100, Status: "new", ReduceOnly: true,
	})
	m.handle(context.Background(), env)

	select {
	case gotEnv := <-send:
		if gotEnv.Topic != "order.hyperliquid.r1.BTC-USDC.exception" {
			t.Errorf("topic = %q, want the .exception topic", gotEnv.Topic)
		}
		var p OrderPayload
		json.Unmarshal(gotEnv.Payload, &p)
		if p.Meta["action"] != "place" {
			t.Errorf("meta.action = %v, want %q", p.Meta["action"], "place")
		}
		if p.Meta["source"] != "hl" {
			t.Errorf("meta.source = %v, want %q", p.Meta["source"], "hl")
		}
	default:
		t.Fatal("expected an exception envelope, got none — the order was not rejected")
	}
	select {
	case extra := <-send:
		t.Fatalf("unexpected extra envelope (order should never have been relayed): %+v", extra)
	default:
	}
}
