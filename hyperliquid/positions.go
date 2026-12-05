package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/rs/xid"
)

// routeSet is a concurrent-safe set of RouteConfigs keyed by route_id.
type routeSet struct {
	mu     sync.RWMutex
	routes map[string]RouteConfig
}

func newRouteSet() *routeSet {
	return &routeSet{routes: make(map[string]RouteConfig)}
}

func (rs *routeSet) set(rc RouteConfig) {
	rs.mu.Lock()
	rs.routes[rc.RouteID] = rc
	rs.mu.Unlock()
}

func (rs *routeSet) delete(routeID string) {
	rs.mu.Lock()
	delete(rs.routes, routeID)
	rs.mu.Unlock()
}

func (rs *routeSet) snapshot() []RouteConfig {
	rs.mu.RLock()
	defer rs.mu.RUnlock()
	out := make([]RouteConfig, 0, len(rs.routes))
	for _, rc := range rs.routes {
		out = append(out, rc)
	}
	return out
}

// accountLiveResyncInterval is how often the last-known account/position
// state is re-published (non-durable) as a safety-net resync for clients
// that missed a live push — independent of, and much more frequent than,
// the durable persistence cadence (see accountDurableWriteInterval).
const accountLiveResyncInterval = 1 * time.Second

// accountDurableWriteInterval is how often the account envelope is
// persisted to Badger (env.Durable=true). Decoupled from
// accountLiveResyncInterval: durability only needs roughly this
// resolution, and writing more often would flood Badger with
// near-duplicate snapshots for no benefit.
const accountDurableWriteInterval = 60 * time.Second

// accountDurableWriteFlatInterval is the durable-write cadence used while
// the account has no open positions. Every durable write mints a fresh
// envelope ID rather than overwriting a prior one, so leaving a flat
// account (state that isn't changing) on the 60s cadence would accumulate
// unbounded near-duplicate history in Badger. Throttling to this much
// slower interval still leaves a sparse trail of balance snapshots for idle
// stretches — see the durableWrite ticker case in runPositionPublisher.
const accountDurableWriteFlatInterval = 15 * time.Minute

// runPositionPublisher drains positionCh and publishes a position envelope on
// position.<venue>.<route_id>.<symbol> for each route in rs whose symbol
// matches, plus an account envelope on account.<venue>.<account_id> for acct
// on every tick, on startup, and on a periodic live-resync tick. The
// live-resync tick also resends the last known payload for every tracked
// symbol (open or flat) — without it, a client disconnected when a position
// changed (e.g. a laptop woken from standby) would never learn the true
// current state, since position updates are otherwise delivered live-only
// (see republishPositionState). Durable persistence of the account envelope
// is on a separate, much slower tick (see accountDurableWriteInterval).
func runPositionPublisher(
	ctx context.Context,
	cfg *Config,
	acct AccountConfig,
	wallet string,
	rs *routeSet,
	positionCh <-chan WsWebData2,
	spotCh <-chan WsSpotState,
	feeCh <-chan feeDelta,
	send chan<- *Envelope,
	positions *sync.Map,
) {
	coinToSymbol := make(map[string]string, len(cfg.Symbols))
	for _, s := range cfg.Symbols {
		coinToSymbol[s.Coin] = s.Symbol
	}

	lastOpen := make(map[string]bool) // symbols with non-zero position after previous update
	var lastDurableWrite time.Time    // see accountDurableWriteFlatInterval

	// state holds the last known payload (open or flat) per symbol, resent in
	// full on every heartbeat tick — see republishPositionState.
	state := make(map[string]*PositionPayload)

	// ledger holds the real cumulative fee paid on each symbol's current
	// still-open position, since it was last flat — see the feeCh case below
	// and the flatten-reset logic in the positionCh case.
	ledger := make(map[string]float64)

	// spotUSDC holds the last-pushed spot-wallet USDC balance, live via the
	// spotState WS subscription (see hl_ws.go) — no REST polling needed.
	// Hyperliquid lets USDC serve as both spot and perps collateral, so the
	// account's total usable value is perps accountValue plus spot USDC, not
	// perps alone.
	var spotUSDC float64

	// Publish once immediately with static fields only, so the account shows
	// up in the Accounts tab even before HL's first clearinghouseState/
	// spotState push arrives (normally near-instant on subscribe, but not
	// guaranteed).
	var lastWD WsWebData2
	publishAccount(ctx, cfg, acct, wallet, lastWD, spotUSDC, ledger, rs, false, send)

	liveResync := time.NewTicker(accountLiveResyncInterval)
	defer liveResync.Stop()
	durableWrite := time.NewTicker(accountDurableWriteInterval)
	defer durableWrite.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-liveResync.C:
			publishAccount(ctx, cfg, acct, wallet, lastWD, spotUSDC, ledger, rs, false, send)
			republishPositionState(ctx, cfg, rs, state, send)
		case <-durableWrite.C:
			if len(lastOpen) > 0 || time.Since(lastDurableWrite) >= accountDurableWriteFlatInterval {
				publishAccount(ctx, cfg, acct, wallet, lastWD, spotUSDC, ledger, rs, true, send)
				lastDurableWrite = time.Now()
			}
		case ws, ok := <-spotCh:
			if !ok {
				return
			}
			spotUSDC = spotUSDCFromState(ws)
			publishAccount(ctx, cfg, acct, wallet, lastWD, spotUSDC, ledger, rs, false, send)
		case fd, ok := <-feeCh:
			if !ok {
				return
			}
			ledger[fd.symbol] += fd.delta
			if p, exists := state[fd.symbol]; exists {
				p.Fee = ledger[fd.symbol]
				publishOnePosition(ctx, cfg, rs.snapshot(), fd.symbol, p, send)
			}
			publishAccount(ctx, cfg, acct, wallet, lastWD, spotUSDC, ledger, rs, false, send)
		case wd, ok := <-positionCh:
			if !ok {
				return
			}
			lastWD = wd
			publishAccount(ctx, cfg, acct, wallet, wd, spotUSDC, ledger, rs, false, send)
			routes := rs.snapshot()
			if len(routes) == 0 {
				continue
			}
			curSeen := make(map[string]bool, len(wd.AssetPositions))
			curOpen := make(map[string]bool, len(wd.AssetPositions))
			for _, ap := range wd.AssetPositions {
				p := ap.Position
				symbol, ok := coinToSymbol[p.Coin]
				if !ok {
					continue
				}
				payload := buildPositionPayload(symbol, p)
				if payload == nil {
					continue
				}
				curSeen[symbol] = true
				if payload.Size > 0 {
					curOpen[symbol] = true
				} else {
					// Flattened as of this update — the fee ledger tracks
					// "since last flat", so reset it now rather than on the
					// next open.
					ledger[symbol] = 0
				}
				payload.Fee = ledger[symbol]
				applyFunding(payload, time.Now())
				state[symbol] = payload
				positions.Store(symbol, signedQty(payload.Side, payload.Size))
				publishOnePosition(ctx, cfg, routes, symbol, payload, send)
			}
			// Publish flat for symbols that were open before but absent from this update.
			for sym := range lastOpen {
				if !curSeen[sym] {
					ledger[sym] = 0
					state[sym] = publishFlatPosition(ctx, cfg, sym, routes, send)
					positions.Store(sym, 0.0)
				}
			}
			lastOpen = curOpen
		}
	}
}

// publishFlatPosition publishes a flat position envelope for symbol and
// returns the payload sent, so the caller can fold it into its
// last-known-state map for republishPositionState.
func publishFlatPosition(ctx context.Context, cfg *Config, symbol string, routes []RouteConfig, send chan<- *Envelope) *PositionPayload {
	payload := &PositionPayload{Symbol: symbol, Side: "flat"}
	publishOnePosition(ctx, cfg, routes, symbol, payload, send)
	return payload
}

// publishOnePosition marshals and sends payload on position.<venue>.<route_id>.<symbol>
// for every route in routes whose symbol matches. Uses the guaranteed-delivery
// send (sendOrderEnv) rather than a best-effort drop — a lost flat update in
// particular leaves the UI with no way to learn a position closed, since
// nothing else re-derives that state (see republishPositionState). Marshals
// per-route (rather than once, reused across routes) because FeePercent is
// matched-route-specific — two routes on the same symbol can carry different
// configured fee rates.
func publishOnePosition(ctx context.Context, cfg *Config, routes []RouteConfig, symbol string, payload *PositionPayload, send chan<- *Envelope) {
	for _, rc := range routes {
		if rc.Symbol != symbol {
			continue
		}
		p := *payload
		p.FeePercent = rc.TakerFeePercent
		raw, _ := json.Marshal(p)
		env := &Envelope{
			ID:      xid.New().String(),
			Type:    TypePosition,
			Version: "1.1",
			TS:      time.Now().UnixNano(),
			Source:  cfg.Name,
			Topic:   fmt.Sprintf("position.%s.%s.%s", cfg.Venue, rc.RouteID, symbol),
			Payload: json.RawMessage(raw),
		}
		sendOrderEnv(ctx, send, env)
	}
}

// firstRouteForSymbol returns the first route in routes matching symbol, for
// use where a single representative FeePercent is needed outside a per-route
// loop (e.g. building the account envelope's embedded positions). When more
// than one route configures a different fee_percent for the same symbol, this
// is an accepted, documented ambiguity — first match wins.
func firstRouteForSymbol(routes []RouteConfig, symbol string) (RouteConfig, bool) {
	for _, rc := range routes {
		if rc.Symbol == symbol {
			return rc, true
		}
	}
	return RouteConfig{}, false
}

// republishPositionState resends the last known payload (open or flat) for
// every tracked symbol. Position updates are delivered
// live only, to whichever clients are subscribed at publish time — a client
// that's disconnected right then (e.g. a laptop woken from standby) misses
// that update permanently, since nothing else ever repeats it, and is left
// showing a stale position indefinitely. Called on the same ticker as the
// account heartbeat in runPositionPublisher so any such gap is closed within
// one interval of reconnecting.
func republishPositionState(ctx context.Context, cfg *Config, rs *routeSet, state map[string]*PositionPayload, send chan<- *Envelope) {
	if len(state) == 0 {
		return
	}
	routes := rs.snapshot()
	if len(routes) == 0 {
		return
	}
	now := time.Now()
	for symbol, payload := range state {
		applyFunding(payload, now)
		publishOnePosition(ctx, cfg, routes, symbol, payload, send)
	}
}

// runRoutesManager seeds per-account route sets from the Quantbook HTTP API on
// startup, then watches the changes feed and applies deltas as they arrive.
// feeChs/seededSymbols let it also trigger replay-based fee-ledger seeding
// (see seedFeeLedgerForSymbol) for any account/symbol pair not already
// seeded at startup — e.g. a route created after this process started. Both
// maps are exclusively owned by this goroutine after main.go hands them off.
func runRoutesManager(ctx context.Context, cfg *Config, routeSets map[string]*routeSet, feeChs map[string]chan feeDelta, seededSymbols map[string]map[string]bool, accountWallets map[string]string, conn *hlConn) {
	if err := seedRoutes(ctx, cfg, routeSets); err != nil {
		log.Printf("positions: seed failed: %v", err)
	}
	for {
		select {
		case <-ctx.Done():
			return
		case env, ok := <-conn.changesCh:
			if !ok {
				return
			}
			var cp ChangesPayload
			if json.Unmarshal(env.Payload, &cp) != nil {
				continue
			}
			var rc RouteConfig
			if json.Unmarshal(cp.Data, &rc) != nil {
				continue
			}
			if rc.Venue != cfg.Venue {
				continue
			}
			rs, ok := routeSets[rc.AccountID]
			if !ok {
				continue
			}
			if cp.Deleted {
				rs.delete(rc.RouteID)
				log.Printf("positions: route %s removed (account %s)", rc.RouteID, rc.AccountID)
				continue
			}
			rs.set(rc)
			log.Printf("positions: route %s added/updated (account %s)", rc.RouteID, rc.AccountID)

			seeded := seededSymbols[rc.AccountID]
			if seeded == nil {
				seeded = make(map[string]bool)
				seededSymbols[rc.AccountID] = seeded
			}
			if seeded[rc.Symbol] {
				continue
			}
			seeded[rc.Symbol] = true
			feeCh, ok := feeChs[rc.AccountID]
			if !ok {
				continue
			}
			wallet := accountWallets[rc.AccountID]
			coin, ok := coinForSymbol(cfg, rc.Symbol)
			if !ok {
				log.Printf("positions: fee ledger seed for account=%s symbol=%s: unknown coin", rc.AccountID, rc.Symbol)
				continue
			}
			go func(rc RouteConfig) {
				sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				val, err := seedFeeLedgerForSymbol(sctx, cfg, rc, wallet, coin)
				if err != nil {
					log.Printf("positions: fee ledger seed for account=%s symbol=%s: %v", rc.AccountID, rc.Symbol, err)
					return
				}
				select {
				case feeCh <- feeDelta{symbol: rc.Symbol, delta: val}:
				case <-ctx.Done():
				}
			}(rc)
		}
	}
}

// seedRoutes fetches all routes from the Quantbook HTTP API and populates routeSets.
func seedRoutes(ctx context.Context, cfg *Config, routeSets map[string]*routeSet) error {
	req, err := http.NewRequestWithContext(ctx, "GET", quantbookHTTPBase(cfg.QuantbookWSURL)+"/routes", nil)
	if err != nil {
		return err
	}
	// Same bearer auth as the WS dial (APIKeyHeader, hl_ws.go) — a
	// Quantbook server with API-key/session auth enabled otherwise 401s this
	// request, and routeSet stays permanently empty.
	if cfg.QuantbookAPIKey != "" {
		req.Header.Set("Authorization", "Bearer "+cfg.QuantbookAPIKey)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var routes []RouteConfig
	if err := json.NewDecoder(resp.Body).Decode(&routes); err != nil {
		return err
	}
	for _, rc := range routes {
		if rc.Venue != cfg.Venue {
			continue
		}
		rs, ok := routeSets[rc.AccountID]
		if !ok {
			continue
		}
		rs.set(rc)
		log.Printf("positions: seeded route %s → account %s", rc.RouteID, rc.AccountID)
	}
	return nil
}

// quantbookHTTPBase derives the HTTP base URL from the Quantbook WebSocket URL.
// "ws://host:port/ws" → "http://host:port"
func quantbookHTTPBase(wsURL string) string {
	u, err := url.Parse(wsURL)
	if err != nil {
		return ""
	}
	switch u.Scheme {
	case "ws":
		u.Scheme = "http"
	case "wss":
		u.Scheme = "https"
	}
	u.Path = ""
	u.RawQuery = ""
	return u.String()
}

func buildPositionPayload(symbol string, p WsPositionData) *PositionPayload {
	szi, err := strconv.ParseFloat(p.Szi, 64)
	if err != nil {
		return nil
	}

	side := "long"
	if szi < 0 {
		side = "short"
	} else if szi == 0 {
		side = "flat"
	}

	payload := &PositionPayload{
		Symbol: symbol,
		Side:   side,
		Size:   math.Abs(szi),
	}
	payload.EntryPrice, _ = strconv.ParseFloat(p.EntryPx, 64)
	payload.UnrealizedPnL, _ = strconv.ParseFloat(p.UnrealizedPnl, 64)
	payload.Margin, _ = strconv.ParseFloat(p.MarginUsed, 64)
	payload.Funding, _ = strconv.ParseFloat(p.CumFunding.SinceOpen, 64)
	if p.LiquidationPx != nil {
		payload.LiqPrice, _ = strconv.ParseFloat(*p.LiquidationPx, 64)
	}
	if posVal, err := strconv.ParseFloat(p.PositionValue, 64); err == nil && szi != 0 {
		payload.MarkPrice = posVal / math.Abs(szi)
	}
	return payload
}

// resolvedAccountID returns acct's AccountID, defaulting to "account-1" when
// unset — the single-account yaml shorthand never populates AccountID, but
// AccountPayload.AccountID is required on the wire.
func resolvedAccountID(acct AccountConfig) string {
	if acct.AccountID != "" {
		return acct.AccountID
	}
	return "account-1"
}

// spotUSDCFromState extracts the USDC entry's total from a spotState WS push
// (see hl_ws.go's subscribeSpotState), returning 0 if no USDC balance entry
// is present.
func spotUSDCFromState(ws WsSpotState) float64 {
	for _, b := range ws.Balances {
		if b.Coin == "USDC" {
			v, _ := strconv.ParseFloat(b.Total, 64)
			return v
		}
	}
	return 0
}

// buildAccountPayload maps one clearinghouseState push (best-effort — wd may
// be the zero value before the first live tick arrives), the last-pushed spot
// USDC balance (see spotUSDCFromState), and acct's static config into an
// AccountPayload. equity and available_balance combine perps and spot —
// Hyperliquid's USDC serves as collateral for both, so a wallet's total
// usable value is the sum, not just whichever side clearinghouseState
// reports. balance maps to spot USDC alone (deposited funds excluding perps
// unrealized PnL, matching aster's totalWalletBalance / lighter's
// collateral). Positions is built straight from wd (not the position
// publisher's `state` map) so it's always exactly as fresh as the rest of the
// payload's dynamic fields, rather than one tick stale. ledger/rs supply the
// real fee paid and the estimated fee_percent rate for each embedded position
// — see firstRouteForSymbol for the fee_percent matching rule when multiple
// routes share a symbol.
func buildAccountPayload(cfg *Config, acct AccountConfig, wallet string, wd WsWebData2, spotUSDC float64, ledger map[string]float64, rs *routeSet) *AccountPayload {
	payload := &AccountPayload{
		AccountID:   resolvedAccountID(acct),
		Venue:       cfg.Venue,
		Wallet:      wallet,
		SlippagePct: cfg.SlippagePct,
		Balance:     spotUSDC,
	}
	perpsValue, _ := strconv.ParseFloat(wd.MarginSummary.AccountValue, 64)
	perpsWithdrawable, _ := strconv.ParseFloat(wd.Withdrawable, 64)
	payload.Equity = perpsValue + spotUSDC
	payload.AvailableBalance = perpsWithdrawable + spotUSDC
	payload.MarginUsed, _ = strconv.ParseFloat(wd.MarginSummary.TotalMarginUsed, 64)

	var routes []RouteConfig
	if rs != nil {
		routes = rs.snapshot()
	}

	coinToSymbol := make(map[string]string, len(cfg.Symbols))
	for _, s := range cfg.Symbols {
		coinToSymbol[s.Coin] = s.Symbol
	}
	for _, ap := range wd.AssetPositions {
		if pnl, err := strconv.ParseFloat(ap.Position.UnrealizedPnl, 64); err == nil {
			payload.UnrealizedPnL += pnl
		}
		symbol, ok := coinToSymbol[ap.Position.Coin]
		if !ok {
			continue
		}
		if p := buildPositionPayload(symbol, ap.Position); p != nil && p.Side != "flat" {
			p.Fee = ledger[symbol]
			if rc, ok := firstRouteForSymbol(routes, symbol); ok {
				p.FeePercent = rc.TakerFeePercent
			}
			payload.Positions = append(payload.Positions, *p)
			payload.TotalFee += p.Fee
		}
	}
	return payload
}

// publishAccount publishes an account envelope for acct on
// account.<venue>.<account_id>, using the guaranteed-delivery send — an
// account update must not be silently dropped, same reasoning as order
// lifecycle events (sendEnv is fine to drop; this isn't). durable marks the
// envelope for persistence — only the account heartbeat tick does this (see
// runPositionPublisher), so live per-tick/startup publishes don't flood
// Badger with near-duplicate snapshots.
func publishAccount(ctx context.Context, cfg *Config, acct AccountConfig, wallet string, wd WsWebData2, spotUSDC float64, ledger map[string]float64, rs *routeSet, durable bool, send chan<- *Envelope) {
	payload := buildAccountPayload(cfg, acct, wallet, wd, spotUSDC, ledger, rs)
	raw, _ := json.Marshal(payload)
	env := &Envelope{
		ID:      xid.New().String(),
		Type:    TypeAccount,
		Version: "1.1",
		TS:      time.Now().UnixNano(),
		Source:  cfg.Name,
		Topic:   fmt.Sprintf("account.%s.%s", cfg.Venue, payload.AccountID),
		Payload: json.RawMessage(raw),
	}
	if durable {
		env.Durable = true
		// 0 = let the Quantbook server apply its account_ttl_seconds default.
		env.TTL = cfg.AccountTTLSeconds
	}
	sendOrderEnv(ctx, send, env)
}
