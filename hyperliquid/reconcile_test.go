package main

import (
	"context"
	"encoding/json"
	"testing"
)

func hlOrderEnv(topic string, payload OrderPayload) *Envelope {
	raw, _ := json.Marshal(payload)
	return &Envelope{Type: TypeOrder, Topic: topic, Payload: raw}
}

func TestLatestOrderState_EmptyEvents(t *testing.T) {
	_, _, ok := latestOrderState(nil)
	if ok {
		t.Fatal("expected ok=false for empty events")
	}
}

func TestLatestOrderState_MalformedLastPayload(t *testing.T) {
	events := []*Envelope{{Payload: json.RawMessage(`not json`)}}
	_, _, ok := latestOrderState(events)
	if ok {
		t.Fatal("expected ok=false for malformed last payload")
	}
}

func TestLatestOrderState_ReturnsLatestPayloadAndCloidFromAnyEvent(t *testing.T) {
	events := []*Envelope{
		hlOrderEnv("order.hyperliquid.r1.BTC-USDC", OrderPayload{OrderID: "o1", Status: "relaying", Meta: map[string]any{"cloid": "0xabc123"}}),
		hlOrderEnv("order.hyperliquid.r1.BTC-USDC.open", OrderPayload{OrderID: "o1", Status: "open"}), // no meta — later event
	}
	p, cloid, ok := latestOrderState(events)
	if !ok {
		t.Fatal("expected ok=true")
	}
	if p.Status != "open" {
		t.Errorf("status = %q, want %q (payload from the LAST event)", p.Status, "open")
	}
	if cloid != "0xabc123" {
		t.Errorf("cloid = %q, want %q (found by searching every event, not just the last)", cloid, "0xabc123")
	}
}

func TestLatestOrderState_NoCloidAnywhere(t *testing.T) {
	events := []*Envelope{
		hlOrderEnv("order.hyperliquid.r1.BTC-USDC", OrderPayload{OrderID: "o1", Status: "exception", Meta: map[string]any{"message": "no adapter"}}),
	}
	p, cloid, ok := latestOrderState(events)
	if !ok || p.Status != "exception" {
		t.Fatalf("got p=%+v ok=%v, want status=exception ok=true", p, ok)
	}
	if cloid != "" {
		t.Errorf("cloid = %q, want empty (never recorded)", cloid)
	}
}

func testHLOrderManager(t *testing.T) (*orderManager, chan *Envelope) {
	t.Helper()
	send := make(chan *Envelope, 8)
	cfg := &Config{Venue: "hyperliquid", Name: "hyperliquid"}
	return &orderManager{cfg: cfg, wallet: "0xwallet", send: send}, send
}

func TestResolveVenueOrder_OpenViaSync_RegistersAndPublishes(t *testing.T) {
	m, send := testHLOrderManager(t)
	p := OrderPayload{OrderID: "o1", Symbol: "BTC-USDC", Qty: 10}
	result := orderStatusResult{Status: "open", Oid: 42}

	m.resolveVenueOrder(context.Background(), "order.hyperliquid.r1.BTC-USDC", p, "0xabc", result, "sync")

	if _, ok := m.oidMap.Load(int64(42)); !ok {
		t.Error("oidMap not re-registered for oid 42")
	}
	if _, ok := m.quantbookMap.Load("o1"); !ok {
		t.Error("quantbookMap not re-registered for order o1")
	}
	if _, ok := m.cloidMap.Load("0xabc"); !ok {
		t.Error("cloidMap not re-registered for cloid 0xabc")
	}
	select {
	case env := <-send:
		if env.Topic != "order.hyperliquid.r1.BTC-USDC.open" {
			t.Errorf("topic = %q, want the .open topic", env.Topic)
		}
	default:
		t.Fatal("sync must publish a confirmation envelope for a still-open order")
	}
}

// TestResolveVenueOrder_OpenViaReconcile_RegistersSilently is the key
// regression guard for reconcileOpenOrders' startup behavior: Quantbook already
// believes the order is open (that's why it was a reconciliation candidate),
// so re-confirming it on every single restart would mint a redundant seq
// entry into the order's history forever — only "sync" (an explicit user
// action expecting a response) should publish.
func TestResolveVenueOrder_OpenViaReconcile_RegistersSilently(t *testing.T) {
	m, send := testHLOrderManager(t)
	p := OrderPayload{OrderID: "o1", Symbol: "BTC-USDC", Qty: 10}
	result := orderStatusResult{Status: "open", Oid: 42}

	m.resolveVenueOrder(context.Background(), "order.hyperliquid.r1.BTC-USDC", p, "0xabc", result, "reconcile")

	if _, ok := m.oidMap.Load(int64(42)); !ok {
		t.Error("oidMap not re-registered for oid 42")
	}
	select {
	case env := <-send:
		t.Fatalf("reconcile must not publish for a still-open order, got %+v", env)
	default:
	}
}

func TestResolveVenueOrder_Filled_ResolvesTerminal(t *testing.T) {
	m, send := testHLOrderManager(t)
	p := OrderPayload{OrderID: "o1", Symbol: "BTC-USDC", Qty: 10}
	m.oidMap.Store(int64(42), &activeOrder{orig: p, cloid: "0xabc"})
	m.quantbookMap.Store("o1", int64(42))
	m.cloidMap.Store("0xabc", &activeOrder{orig: p, cloid: "0xabc"})
	result := orderStatusResult{Status: "filled", Oid: 42}

	m.resolveVenueOrder(context.Background(), "order.hyperliquid.r1.BTC-USDC", p, "0xabc", result, "reconcile")

	if _, ok := m.oidMap.Load(int64(42)); ok {
		t.Error("oidMap entry should be removed once resolved as filled")
	}
	if _, ok := m.quantbookMap.Load("o1"); ok {
		t.Error("quantbookMap entry should be removed once resolved as filled")
	}
	env := <-send
	if env.Topic != "order.hyperliquid.r1.BTC-USDC.filled" {
		t.Errorf("topic = %q, want the .filled topic", env.Topic)
	}
	var pl OrderPayload
	json.Unmarshal(env.Payload, &pl)
	if pl.Status != "filled" || pl.FilledQty != 10 {
		t.Errorf("payload = %+v, want status=filled filled_qty=10", pl)
	}
	if pl.Meta["source"] != "reconcile" {
		t.Errorf("meta.source = %v, want %q", pl.Meta["source"], "reconcile")
	}
}

func TestResolveVenueOrder_Cancelled_ResolvesTerminal(t *testing.T) {
	m, send := testHLOrderManager(t)
	p := OrderPayload{OrderID: "o1", Symbol: "BTC-USDC", Qty: 10}
	result := orderStatusResult{Status: "canceled", Oid: 42}

	m.resolveVenueOrder(context.Background(), "order.hyperliquid.r1.BTC-USDC", p, "0xabc", result, "reconcile")

	env := <-send
	if env.Topic != "order.hyperliquid.r1.BTC-USDC.cancelled" {
		t.Errorf("topic = %q, want the .cancelled topic", env.Topic)
	}
	var pl OrderPayload
	json.Unmarshal(env.Payload, &pl)
	if pl.Meta["source"] != "reconcile" {
		t.Errorf("meta.source = %v, want %q", pl.Meta["source"], "reconcile")
	}
}

func TestResolveVenueOrder_UnknownOid_PublishesException(t *testing.T) {
	m, send := testHLOrderManager(t)
	p := OrderPayload{OrderID: "o1", Symbol: "BTC-USDC", Qty: 10}
	result := orderStatusResult{Status: "unknownOid"}

	m.resolveVenueOrder(context.Background(), "order.hyperliquid.r1.BTC-USDC", p, "0xabc", result, "reconcile")

	env := <-send
	if env.Topic != "order.hyperliquid.r1.BTC-USDC.exception" {
		t.Errorf("topic = %q, want the .exception topic", env.Topic)
	}
	var pl OrderPayload
	json.Unmarshal(env.Payload, &pl)
	if pl.Meta["action"] != "reconcile" {
		t.Errorf("meta.action = %v, want %q", pl.Meta["action"], "reconcile")
	}
	if pl.Meta["source"] != "hl" {
		t.Errorf("meta.source = %v, want %q (venue identifier, unrelated to trigger)", pl.Meta["source"], "hl")
	}
}

func TestResolveVenueOrder_UnhandledStatus_PublishesException(t *testing.T) {
	m, send := testHLOrderManager(t)
	p := OrderPayload{OrderID: "o1", Symbol: "BTC-USDC", Qty: 10}
	result := orderStatusResult{Status: "rejected"}

	m.resolveVenueOrder(context.Background(), "order.hyperliquid.r1.BTC-USDC", p, "0xabc", result, "reconcile")

	env := <-send
	if env.Topic != "order.hyperliquid.r1.BTC-USDC.exception" {
		t.Errorf("topic = %q, want the .exception topic", env.Topic)
	}
}
