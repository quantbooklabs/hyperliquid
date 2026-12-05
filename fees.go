package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strings"
	"time"
)

// feeDelta carries an incremental change to a symbol's real-fee ledger, sent
// from orderManager's fee-accumulation call sites (processUserFill) to
// runPositionPublisher's per-symbol ledger. Also used to inject a one-shot
// seed value computed by seedFeeLedgerForSymbol — a delta against a ledger
// starting at 0 is exactly the reconstructed total.
type feeDelta struct {
	symbol string
	delta  float64
}

// coinForSymbol maps a Quantbook symbol (e.g. "BTC-USDC") to its HL coin (e.g.
// "BTC") via cfg.Symbols.
func coinForSymbol(cfg *Config, symbol string) (string, bool) {
	for _, s := range cfg.Symbols {
		if s.Symbol == symbol {
			return s.Coin, true
		}
	}
	return "", false
}

// feeLedgerEpsilon is the zero-crossing tolerance used to detect a position
// flattening while reconstructing fee history — matches the convention used
// elsewhere in this codebase (see cmd/sandbox/positions.go's positionEpsilon).
const feeLedgerEpsilon = 1e-9

// orderReplaySuffixes are the subtopics an order's lifecycle events are
// durably published under. It is the server's full set of order lifecycle
// subtopics — /replay matches an exact topic, so an order's full history has
// to be gathered by querying each suffix separately and merging.
var orderReplaySuffixes = []string{"", ".relaying", ".open", ".filled", ".cancelled", ".exception"}

// replayTopic POSTs to /replay for one exact topic and returns all matching
// envelopes (server order, typically newest-first for direction=desc).
func replayTopic(ctx context.Context, quantbookWSURL, quantbookAPIKey, topic string, limit int) ([]*Envelope, error) {
	body, _ := json.Marshal(map[string]any{
		"topic":     topic,
		"direction": "desc",
		"limit":     limit,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, quantbookHTTPBase(quantbookWSURL)+"/replay", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	// Same bearer auth as the WS dial (APIKeyHeader, hl_ws.go) — a
	// Quantbook server with API-key/session auth enabled otherwise 401s this
	// request.
	if quantbookAPIKey != "" {
		req.Header.Set("Authorization", "Bearer "+quantbookAPIKey)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("replay %s: status %d", topic, resp.StatusCode)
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

// reconstructFeeLedger walks an unsorted, merged set of order-lifecycle
// envelopes (every subtopic of one order topic) and reconstructs the fee
// paid on the current still-open position since it was last flat. It sorts
// chronologically, then replays each order's cumulative Fee/FilledQty as
// deltas against the last-seen value for that order_id (mirroring how each
// connector already accumulates Fee live, e.g. processUserFill's `ao.orig.Fee
// += fee`), tracking a running signed net position size and zeroing the fee
// accumulator whenever that net size crosses through flat.
//
// currentNetQty anchors the reconstruction to a known ground truth — the
// venue's live-reported signed position size (positive = long, negative =
// short) — rather than assuming the position was flat at the oldest order
// visible in the replay window. That assumption is wrong on any account with
// trading history before the window (very common: repeated open/close test
// cycles, or simply a position older than the window), and when wrong it
// merges what are actually several already-closed round trips into one,
// since the reconstruction's own running total then never happens to land
// back on exactly zero and so never resets. Anchoring works by computing the
// net signed delta across the whole window in a first pass, then offsetting
// the running total in the main pass so it ends at currentNetQty instead of
// wherever an assumed-zero start would have landed — every historical
// zero-crossing along the way shifts by the same constant offset, so this is
// equivalent to walking backward from a known-correct present rather than
// forward from an unknown past.
//
// Pure function — no I/O — so it's directly unit-testable against a
// hand-built envelope sequence, independent of the HTTP replay call.
//
// Known limitations, both accepted and not solved further:
//   - Order envelopes are TTL-bounded and replayTopic caps at a fixed limit
//     per subtopic, so a position open longer than that retained history
//     will undercount the portion beyond the horizon — the anchor fixes the
//     *net quantity* trajectory, but fee events that fell out of the window
//     entirely are still invisible to feeAcc.
//   - A single order whose entire fill lands in one lifecycle event (e.g. an
//     IOC/market order matched in one shot against the book) and whose size
//     flips the net position past flat without landing exactly on it will
//     not trigger a reset — the reconstruction only resets when the running
//     net size lands at (near) zero after an event, since a mid-event
//     crossing can't be cleanly attributed between the closed and reopened
//     lots from one aggregate Fee delta alone. In practice most fills
//     decompose into multiple partial events (see processUserFill, called
//     once per underlying WS fill), so this only affects a true single-fill
//     flip.
func reconstructFeeLedger(events []*Envelope, currentNetQty float64) float64 {
	sorted := make([]*Envelope, len(events))
	copy(sorted, events)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].TS != sorted[j].TS {
			return sorted[i].TS < sorted[j].TS
		}
		return sorted[i].ID < sorted[j].ID
	})

	type step struct {
		orderID   string
		fee       float64
		filledQty float64
		side      string
	}
	steps := make([]step, 0, len(sorted))
	for _, env := range sorted {
		var p OrderPayload
		if err := json.Unmarshal(env.Payload, &p); err != nil || p.OrderID == "" {
			continue
		}
		steps = append(steps, step{orderID: p.OrderID, fee: p.Fee, filledQty: p.FilledQty, side: p.Side})
	}

	// First pass: total signed net delta across the whole window, so the
	// second pass can start from the offset that makes it end at
	// currentNetQty instead of assuming a flat start.
	lastFilled1 := make(map[string]float64)
	var totalDelta float64
	for _, s := range steps {
		filledDelta := s.filledQty - lastFilled1[s.orderID]
		lastFilled1[s.orderID] = s.filledQty
		if s.side == "sell" {
			filledDelta = -filledDelta
		}
		totalDelta += filledDelta
	}
	anchor := currentNetQty - totalDelta

	// Second pass: the real walk, now correctly anchored.
	lastFee := make(map[string]float64)
	lastFilled2 := make(map[string]float64)
	netQty, feeAcc := anchor, 0.0
	for _, s := range steps {
		feeAcc += s.fee - lastFee[s.orderID]
		lastFee[s.orderID] = s.fee

		filledDelta := s.filledQty - lastFilled2[s.orderID]
		lastFilled2[s.orderID] = s.filledQty
		if s.side == "sell" {
			filledDelta = -filledDelta
		}
		netQty += filledDelta

		if math.Abs(netQty) < feeLedgerEpsilon {
			feeAcc = 0
		}
	}
	return feeAcc
}

// seedFeeLedgerForSymbol reconstructs the fee-since-last-flatten for rc's
// symbol by replaying its durable order-lifecycle history across every
// lifecycle subtopic, anchored against the venue's live-reported signed
// position size (see reconstructFeeLedger's doc comment for why the anchor
// is necessary). wallet is the account's HL query address; coin is the HL
// coin for rc.Symbol (e.g. "BTC" for "BTC-USDC"). startTS is captured before
// the replay calls fire and used to discard any envelope published at or
// after it, so a fill that lands live (via feeCh) while this fetch is in
// flight isn't double-counted — once here, once through the live path.
func seedFeeLedgerForSymbol(ctx context.Context, cfg *Config, rc RouteConfig, wallet, coin string) (float64, error) {
	currentNetQty, err := fetchSignedPositionSize(ctx, cfg.HLRestURL, wallet, coin)
	if err != nil {
		return 0, err
	}
	if math.Abs(currentNetQty) < feeLedgerEpsilon {
		// Flat right now — no replay needed, there's nothing to attribute
		// fee to. Also sidesteps the reconstruction's known limitations
		// entirely for the common "nothing open" case.
		return 0, nil
	}

	startTS := time.Now().UnixNano()

	var all []*Envelope
	for _, suffix := range orderReplaySuffixes {
		envs, err := replayTopic(ctx, cfg.QuantbookWSURL, cfg.QuantbookAPIKey, rc.Topics.Order+suffix, 500)
		if err != nil {
			return 0, err
		}
		all = append(all, envs...)
	}

	bounded := make([]*Envelope, 0, len(all))
	for _, env := range all {
		if env.TS < startTS {
			bounded = append(bounded, env)
		}
	}
	return reconstructFeeLedger(bounded, currentNetQty), nil
}
