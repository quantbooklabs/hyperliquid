package main

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

func TestProcessUserFillAccumulatesFee(t *testing.T) {
	sendCh := make(chan *Envelope, 4)
	feeCh := make(chan feeDelta, 4)
	m := &orderManager{
		cfg:          &Config{Venue: "hyperliquid", Name: "hyperliquid"},
		coinToSymbol: map[string]string{"BTC": "BTC-USDC"},
		feeCh:        feeCh,
		send:         sendCh,
	}
	ao := &activeOrder{
		baseTopic: "order.hyperliquid.r1.BTC-USDC",
		orig:      OrderPayload{OrderID: "o1", Symbol: "BTC-USDC", Side: "buy", Qty: 10},
	}
	m.oidMap.Store(int64(99), ao)

	// Fee negative on this fill (rebate), then positive on the next — both
	// should accumulate onto the order's running total, and each non-zero
	// fee should also fan out as a feeDelta for the position ledger.
	m.processUserFill(context.Background(), WsFill{Oid: 99, Coin: "BTC", Sz: "4", Fee: "-0.1", FeeToken: "USDC"})
	if ao.orig.Fee != -0.1 {
		t.Fatalf("Fee after first fill = %v, want -0.1", ao.orig.Fee)
	}
	if ao.orig.FeeAsset != "USDC" {
		t.Fatalf("FeeAsset after first fill = %q, want %q", ao.orig.FeeAsset, "USDC")
	}
	select {
	case fd := <-feeCh:
		if fd.symbol != "BTC-USDC" || fd.delta != -0.1 {
			t.Fatalf("feeDelta after first fill = %+v, want {BTC-USDC -0.1}", fd)
		}
	default:
		t.Fatal("expected a feeDelta on feeCh after first fill")
	}

	m.processUserFill(context.Background(), WsFill{Oid: 99, Coin: "BTC", Sz: "3", Fee: "0.5", FeeToken: "USDC"})
	if ao.orig.Fee != 0.4 {
		t.Fatalf("Fee after second fill = %v, want 0.4 (-0.1 + 0.5)", ao.orig.Fee)
	}
	select {
	case fd := <-feeCh:
		if fd.symbol != "BTC-USDC" || fd.delta != 0.5 {
			t.Fatalf("feeDelta after second fill = %+v, want {BTC-USDC 0.5}", fd)
		}
	default:
		t.Fatal("expected a feeDelta on feeCh after second fill")
	}
}

// TestProcessUserFillForwardsFeeAfterOrderEvicted guards against the race
// this test is named for: HL delivers the terminal "filled" orderUpdates
// event (which evicts oidMap in processFill) and this userFills fill event
// (carrying the fee) as two independent WS pushes with no ordering
// guarantee — for a market order they typically land back-to-back. The fee
// must still reach the position ledger via feeCh even when the order is no
// longer tracked in oidMap, since it's attributed by the fill's own Coin
// field rather than by looking up the evicted order.
func TestProcessUserFillForwardsFeeAfterOrderEvicted(t *testing.T) {
	sendCh := make(chan *Envelope, 4)
	feeCh := make(chan feeDelta, 4)
	m := &orderManager{
		cfg:          &Config{Venue: "hyperliquid", Name: "hyperliquid"},
		coinToSymbol: map[string]string{"BTC": "BTC-USDC"},
		feeCh:        feeCh,
		send:         sendCh,
	}
	// Deliberately no oidMap entry for oid 99 — simulates processFill's
	// OrderStatusFilled handler already having evicted it.

	m.processUserFill(context.Background(), WsFill{Oid: 99, Coin: "BTC", Sz: "4", Fee: "0.5", FeeToken: "USDC"})
	select {
	case fd := <-feeCh:
		if fd.symbol != "BTC-USDC" || fd.delta != 0.5 {
			t.Fatalf("feeDelta = %+v, want {BTC-USDC 0.5}", fd)
		}
	default:
		t.Fatal("expected a feeDelta on feeCh even though the order was already evicted from oidMap")
	}
}

// TestProcessFill_FilledStatusBeforeUserFillDefersPublish covers the other
// side of the same HL race as TestProcessUserFillForwardsFeeAfterOrderEvicted:
// orderUpdates reports OrderStatusFilled before the userFills message
// carrying the fill's fee has arrived. processFill must not evict the order
// or publish "filled" yet — publishing now would ship an envelope with a
// zero/incomplete Fee, and evicting would make that fee unrecoverable once
// the trailing userFills message lands. processUserFill, once it catches
// filledQty up to Qty, must finish the job: evict and publish "filled" with
// the complete accumulated Fee.
func TestProcessFill_FilledStatusBeforeUserFillDefersPublish(t *testing.T) {
	sendCh := make(chan *Envelope, 4)
	feeCh := make(chan feeDelta, 4)
	m := &orderManager{
		cfg:          &Config{Venue: "hyperliquid", Name: "hyperliquid"},
		coinToSymbol: map[string]string{"BTC": "BTC-USDC"},
		feeCh:        feeCh,
		send:         sendCh,
	}
	ao := &activeOrder{
		baseTopic: "order.hyperliquid.r1.BTC-USDC",
		orig:      OrderPayload{OrderID: "o1", Symbol: "BTC-USDC", Side: "buy", Qty: 10},
	}
	m.oidMap.Store(int64(99), ao)
	m.quantbookMap.Store("o1", int64(99))
	m.cloidMap.Store("", ao)

	// orderUpdates "filled" arrives first — filledQty (0) hasn't caught up to
	// Qty (10) yet.
	m.processFill(context.Background(), WsOrder{Order: WsBasicOrder{Oid: 99, Sz: "0"}, Status: OrderStatusFilled})
	if !ao.pendingFilled {
		t.Fatal("expected pendingFilled=true after premature OrderStatusFilled")
	}
	select {
	case env := <-sendCh:
		t.Fatalf("expected no envelope published yet, got %+v", env)
	default:
	}
	if _, ok := m.oidMap.Load(int64(99)); !ok {
		t.Fatal("order should not be evicted from oidMap while fee data is still pending")
	}

	// The trailing userFills message now arrives, completing the fill and
	// carrying the fee.
	m.processUserFill(context.Background(), WsFill{Oid: 99, Coin: "BTC", Sz: "10", Fee: "0.75", FeeToken: "USDC"})

	select {
	case fd := <-feeCh:
		if fd.symbol != "BTC-USDC" || fd.delta != 0.75 {
			t.Fatalf("feeDelta = %+v, want {BTC-USDC 0.75}", fd)
		}
	default:
		t.Fatal("expected a feeDelta on feeCh")
	}

	select {
	case env := <-sendCh:
		var p OrderPayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			t.Fatalf("unmarshal payload: %v", err)
		}
		if p.Status != "filled" {
			t.Fatalf("Status = %q, want %q", p.Status, "filled")
		}
		if p.Fee != 0.75 {
			t.Fatalf("Fee = %v, want 0.75 (the deferred publish must carry the complete fee)", p.Fee)
		}
	default:
		t.Fatal("expected the deferred \"filled\" envelope to publish once filledQty caught up")
	}
	if _, ok := m.oidMap.Load(int64(99)); ok {
		t.Fatal("order should be evicted from oidMap once the deferred \"filled\" publishes")
	}
	if _, ok := m.quantbookMap.Load("o1"); ok {
		t.Fatal("quantbookMap entry should be evicted once the deferred \"filled\" publishes")
	}
}

func TestProcessUserFillIgnoresUnparseableFee(t *testing.T) {
	sendCh := make(chan *Envelope, 4)
	m := &orderManager{cfg: &Config{Venue: "hyperliquid", Name: "hyperliquid"}, send: sendCh}
	ao := &activeOrder{
		baseTopic: "order.hyperliquid.r1.BTC-USDC",
		orig:      OrderPayload{OrderID: "o1", Symbol: "BTC-USDC", Side: "buy", Qty: 10},
	}
	m.oidMap.Store(int64(99), ao)

	m.processUserFill(context.Background(), WsFill{Oid: 99, Sz: "4", Fee: ""})
	if ao.orig.Fee != 0 {
		t.Errorf("Fee = %v, want 0 (unparseable fee left unaccumulated)", ao.orig.Fee)
	}
}

// TestProcessUserFillNilFeeChDoesNotBlock guards against a nil feeCh (e.g. an
// orderManager built without newOrderManager, as several other tests in this
// file do) hanging processUserFill — sending on a nil channel blocks
// forever, so the nil check in processUserFill is load-bearing, not just
// defensive dead code.
func TestProcessUserFillNilFeeChDoesNotBlock(t *testing.T) {
	sendCh := make(chan *Envelope, 4)
	m := &orderManager{cfg: &Config{Venue: "hyperliquid", Name: "hyperliquid"}, send: sendCh}
	ao := &activeOrder{
		baseTopic: "order.hyperliquid.r1.BTC-USDC",
		orig:      OrderPayload{OrderID: "o1", Symbol: "BTC-USDC", Side: "buy", Qty: 10},
	}
	m.oidMap.Store(int64(99), ao)

	done := make(chan struct{})
	go func() {
		m.processUserFill(context.Background(), WsFill{Oid: 99, Sz: "4", Fee: "0.5"})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("processUserFill should not block when feeCh is nil")
	}
}
