package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ethereum/go-ethereum/crypto"
)

// testExchangeServer stands in for HL's /exchange endpoint, capturing the
// posted OrderAction/BatchModifyAction body and always reporting the single
// order as resting.
func testExchangeServer(t *testing.T, capture *OrderWire) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var envelope struct {
			Action struct {
				Orders   []OrderWire  `json:"orders"`
				Modifies []ModifyWire `json:"modifies"`
			} `json:"action"`
		}
		if err := json.NewDecoder(r.Body).Decode(&envelope); err != nil {
			t.Fatalf("decode request body: %v", err)
		}
		switch {
		case len(envelope.Action.Orders) == 1:
			*capture = envelope.Action.Orders[0]
		case len(envelope.Action.Modifies) == 1:
			*capture = envelope.Action.Modifies[0].Order
		default:
			t.Fatalf("unexpected request body shape: %+v", envelope)
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "ok",
			"response": map[string]any{
				"type": "order",
				"data": map[string]any{
					"statuses": []map[string]any{
						{"resting": map[string]any{"oid": 1}},
					},
				},
			},
		})
	}))
}

func testKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	pk, err := ecdsa.GenerateKey(crypto.S256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	return pk
}

func TestPlaceOrder_ReduceOnlyAndPostOnly(t *testing.T) {
	cases := []struct {
		name       string
		reduceOnly bool
		postOnly   bool
		wantTif    Tif
	}{
		{"neither", false, false, TifGtc},
		{"reduceOnly", true, false, TifGtc},
		{"postOnly", false, true, TifAlo},
		{"both", true, true, TifAlo},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var captured OrderWire
			srv := testExchangeServer(t, &captured)
			defer srv.Close()

			cfg := &Config{HLRestURL: srv.URL}
			req := OrderRequest{Coin: "ETH", IsBuy: true, Price: 2000, Size: 1, ReduceOnly: tc.reduceOnly, PostOnly: tc.postOnly}
			if _, err := placeOrder(context.Background(), cfg, testKey(t), "", 0, req, nil); err != nil {
				t.Fatalf("placeOrder: %v", err)
			}
			if captured.ReduceOnly != tc.reduceOnly {
				t.Errorf("wire.ReduceOnly = %v, want %v", captured.ReduceOnly, tc.reduceOnly)
			}
			if captured.OrderType.Limit == nil || captured.OrderType.Limit.Tif != tc.wantTif {
				t.Errorf("wire.OrderType.Limit.Tif = %+v, want %v", captured.OrderType.Limit, tc.wantTif)
			}
		})
	}
}

func TestPlaceOrder_PostOnlyIgnoredForMarketOrder(t *testing.T) {
	var captured OrderWire
	srv := testExchangeServer(t, &captured)
	defer srv.Close()

	cfg := &Config{HLRestURL: srv.URL}
	book := &L2Book{Levels: [][]L2Level{
		{{Px: 1999, Sz: 1}},
		{{Px: 2001, Sz: 1}},
	}}
	req := OrderRequest{Coin: "ETH", IsBuy: true, Price: 0, Size: 1, PostOnly: true}
	if _, err := placeOrder(context.Background(), cfg, testKey(t), "", 0, req, book); err != nil {
		t.Fatalf("placeOrder: %v", err)
	}
	if captured.OrderType.Limit == nil || captured.OrderType.Limit.Tif != TifIoc {
		t.Errorf("market order with post_only: Tif = %+v, want %v (post_only should be ignored)", captured.OrderType.Limit, TifIoc)
	}
}

func TestModifyOrder_ReduceOnlyAndPostOnly(t *testing.T) {
	var captured OrderWire
	srv := testExchangeServer(t, &captured)
	defer srv.Close()

	cfg := &Config{HLRestURL: srv.URL}
	if _, err := modifyOrder(context.Background(), cfg, testKey(t), "", 0, 1, true, 2000, 1, true, true); err != nil {
		t.Fatalf("modifyOrder: %v", err)
	}
	if !captured.ReduceOnly {
		t.Errorf("wire.ReduceOnly = false, want true")
	}
	if captured.OrderType.Limit == nil || captured.OrderType.Limit.Tif != TifAlo {
		t.Errorf("wire.OrderType.Limit.Tif = %+v, want %v", captured.OrderType.Limit, TifAlo)
	}
}

// TestQueryOrderStatusParsesOid guards the nested "order.order.oid" field
// used by syncOrder to re-register tracking maps after a restart — payload
// shape per Hyperliquid's documented orderStatus response.
func TestQueryOrderStatusParsesOid(t *testing.T) {
	const sample = `{
		"status": "order",
		"order": {
			"order": {
				"coin": "ETH",
				"side": "A",
				"limitPx": "2412.7",
				"sz": "0.0",
				"oid": 91490942,
				"timestamp": 1724361546645,
				"triggerCondition": "N/A",
				"isTrigger": false,
				"triggerPx": "0.0",
				"children": [],
				"isPositionTpsl": false,
				"reduceOnly": true,
				"orderType": "Market",
				"origSz": "0.0076",
				"tif": "FrontendMarket",
				"cloid": null
			},
			"status": "open",
			"statusTimestamp": 1724361546645
		}
	}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(sample))
	}))
	defer srv.Close()

	result, err := queryOrderStatus(context.Background(), srv.URL, "0xUSER", int64(91490942))
	if err != nil {
		t.Fatalf("queryOrderStatus: %v", err)
	}
	if result.Status != "open" {
		t.Errorf("Status = %q, want open", result.Status)
	}
	if result.Oid != 91490942 {
		t.Errorf("Oid = %d, want 91490942", result.Oid)
	}
}

func TestQueryOrderStatusUnknownOid(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]string{"status": "unknownOid"})
	}))
	defer srv.Close()

	result, err := queryOrderStatus(context.Background(), srv.URL, "0xUSER", int64(1))
	if err != nil {
		t.Fatalf("queryOrderStatus: %v", err)
	}
	if result.Status != "unknownOid" || result.Oid != 0 {
		t.Errorf("result = %+v, want {unknownOid 0}", result)
	}
}

// TestFetchOpenOrdersParsesCloid guards the field this cycle's reconciliation
// (reconcile.go) depends on to correlate a venue order back to a Quantbook
// order_id — confirmed against go-hyperliquid's OpenOrder type that "cloid"
// is present on the basic openOrders response (unlike frontendOpenOrders,
// which omits it entirely — see data/hyperliquid-python-sdk's recorded
// cassette for that endpoint).
func TestFetchOpenOrdersParsesCloid(t *testing.T) {
	const sample = `[{"coin":"BTC","side":"B","limitPx":"60000.0","sz":"0.01","oid":123,"timestamp":1700000000000,"origSz":"0.01","cloid":"0xabc123"},
		{"coin":"ETH","side":"A","limitPx":"3000.0","sz":"0.5","oid":124,"timestamp":1700000000001,"origSz":"0.5","cloid":null}]`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(sample))
	}))
	defer srv.Close()

	orders, err := fetchOpenOrders(context.Background(), srv.URL, "0xUSER")
	if err != nil {
		t.Fatalf("fetchOpenOrders: %v", err)
	}
	if len(orders) != 2 {
		t.Fatalf("len(orders) = %d, want 2", len(orders))
	}
	if orders[0].Cloid == nil || *orders[0].Cloid != "0xabc123" {
		t.Errorf("orders[0].Cloid = %v, want 0xabc123", orders[0].Cloid)
	}
	if orders[0].Oid != 123 || orders[0].Coin != "BTC" {
		t.Errorf("orders[0] = %+v, want oid=123 coin=BTC", orders[0])
	}
	if orders[1].Cloid != nil {
		t.Errorf("orders[1].Cloid = %v, want nil", orders[1].Cloid)
	}
}
