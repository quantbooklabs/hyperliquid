package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
)

// fetchOpenOrderIDs POSTs to /orders/open and returns the order_ids Quantbook
// currently believes are open for baseTopic — the sequencer's authoritative
// live open-orders index, immune to the
// 500-event-per-topic replay-window truncation replayTopic (fees.go) is
// subject to. Mirrors replayTopic's request/auth shape.
func fetchOpenOrderIDs(ctx context.Context, quantbookWSURL, quantbookAPIKey, baseTopic string) ([]string, error) {
	body, _ := json.Marshal(map[string]any{"topic": baseTopic})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, quantbookHTTPBase(quantbookWSURL)+"/orders/open", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if quantbookAPIKey != "" {
		req.Header.Set("Authorization", "Bearer "+quantbookAPIKey)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		errBody, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("orders/open %s: status %d: %s", baseTopic, resp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	var ids []string
	if err := json.NewDecoder(resp.Body).Decode(&ids); err != nil {
		return nil, err
	}
	return ids, nil
}

// fetchOrderHistory POSTs to /orders/replay and returns one order's full
// lifecycle, already in strict server-assigned seq order — unlike
// replayTopic, no per-topic merging is needed since the sequencer indexes an
// order's history globally by order_id.
func fetchOrderHistory(ctx context.Context, quantbookWSURL, quantbookAPIKey, orderID string) ([]*Envelope, error) {
	body, _ := json.Marshal(map[string]any{"order_id": orderID})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, quantbookHTTPBase(quantbookWSURL)+"/orders/replay", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if quantbookAPIKey != "" {
		req.Header.Set("Authorization", "Bearer "+quantbookAPIKey)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		errBody, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("orders/replay %s: status %d: %s", orderID, resp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	var results []*Envelope
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var env Envelope
		if json.Unmarshal([]byte(line), &env) == nil {
			results = append(results, &env)
		}
	}
	return results, sc.Err()
}

// latestOrderState reduces one order's full lifecycle history (from
// fetchOrderHistory, already in seq order) to the payload of its most recent
// event, plus the cloid recorded on it. Searches every event for cloid
// rather than trusting only the latest one — a later event (e.g. an
// exception) can carry different/absent meta than the "relaying"/"place"
// event that originally recorded it, same reasoning as the identical
// fallback in terminal/src/lib/LadderPanel.svelte's syncOrder. ok is false
// only when events is empty or its last entry fails to decode.
func latestOrderState(events []*Envelope) (p OrderPayload, cloid string, ok bool) {
	if len(events) == 0 {
		return OrderPayload{}, "", false
	}
	if err := json.Unmarshal(events[len(events)-1].Payload, &p); err != nil {
		return OrderPayload{}, "", false
	}
	for _, env := range events {
		var ep OrderPayload
		if json.Unmarshal(env.Payload, &ep) != nil {
			continue
		}
		if raw, exists := ep.Meta["cloid"]; exists {
			if cs, isString := raw.(string); isString && cs != "" {
				cloid = cs
				break
			}
		}
	}
	return p, cloid, true
}

// reconcileOpenOrders reconciles one route's Quantbook-believed-open orders
// against Hyperliquid's actual live order state. Runs once at startup (see
// main.go), after routes are seeded and before this account's orderManager
// has processed any live traffic — quantbookMap/oidMap/cloidMap start empty on
// every process start even though orders may genuinely still be resting (or
// may have already filled/cancelled) on the venue while this connector was
// down. This is the direct fix for orders that show open in Quantbook long
// after they actually filled on the venue.
func (m *orderManager) reconcileOpenOrders(ctx context.Context, rc RouteConfig) {
	openIDs, err := fetchOpenOrderIDs(ctx, m.cfg.QuantbookWSURL, m.cfg.QuantbookAPIKey, rc.Topics.Order)
	if err != nil {
		log.Printf("hl: reconcile %s: fetch open orders: %v", rc.Topics.Order, err)
		return
	}
	if len(openIDs) == 0 {
		return
	}

	// One bulk call covers every coin for this wallet — HL's openOrders has
	// no per-coin/market filter, unlike lighter's getOrders — so this is
	// shared across every route reconcileOpenOrders is called for on this
	// account, not refetched per route. Anything absent from this snapshot
	// falls back to a single per-order queryOrderStatus call (by cloid),
	// which is the only way to distinguish filled from cancelled from
	// rejected for an order HL no longer considers open.
	venueOpen, err := fetchOpenOrders(ctx, m.cfg.HLRestURL, m.wallet)
	if err != nil {
		log.Printf("hl: reconcile %s: fetch venue open orders: %v", rc.Topics.Order, err)
		return
	}
	byCloid := make(map[string]WsBasicOrder, len(venueOpen))
	for _, o := range venueOpen {
		if o.Cloid != nil && *o.Cloid != "" {
			byCloid[*o.Cloid] = o
		}
	}

	log.Printf("hl: reconcile %s: %d Quantbook-open order(s) against %d venue-open order(s)",
		rc.Topics.Order, len(openIDs), len(venueOpen))

	for _, orderID := range openIDs {
		events, err := fetchOrderHistory(ctx, m.cfg.QuantbookWSURL, m.cfg.QuantbookAPIKey, orderID)
		if err != nil {
			log.Printf("hl: reconcile order=%s: fetch history: %v", orderID, err)
			continue
		}
		p, cloid, ok := latestOrderState(events)
		if !ok {
			log.Printf("hl: reconcile order=%s: no history found", orderID)
			continue
		}
		if cloid == "" {
			log.Printf("hl: reconcile order=%s: no cloid on record — cannot correlate to a venue order, skipping", orderID)
			continue
		}

		orig := p
		orig.Status = "new"

		if wo, found := byCloid[cloid]; found {
			// Still resting — re-register directly from the bulk snapshot,
			// no per-order query needed.
			ao := &activeOrder{baseTopic: rc.Topics.Order, orig: orig, cloid: cloid}
			m.quantbookMap.Store(orderID, wo.Oid)
			m.oidMap.Store(wo.Oid, ao)
			m.cloidMap.Store(cloid, ao)
			log.Printf("hl: reconcile order=%s cloid=%s: still open, re-registered", orderID, cloid)
			continue
		}

		// Not in the open snapshot — query its terminal status directly.
		log.Printf("hl: reconcile query order=%s cloid=%s", orderID, cloid)
		result, err := queryOrderStatus(ctx, m.cfg.HLRestURL, m.wallet, cloid)
		if err != nil {
			log.Printf("hl: reconcile order=%s cloid=%s: query status: %v", orderID, cloid, err)
			continue
		}
		log.Printf("hl: reconcile order=%s cloid=%s status=%s", orderID, cloid, result.Status)
		m.resolveVenueOrder(ctx, rc.Topics.Order, orig, cloid, result, "reconcile")
	}
}
