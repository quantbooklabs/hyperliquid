package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rs/xid"
)

// activeOrder holds everything needed to publish fill/cancel events for one
// in-flight order. Stored in oidMap keyed by the Hyperliquid OID and in
// cloidMap keyed by the client order ID (set before the REST call to survive
// the race where a WS fill arrives before placeOrder returns).
type activeOrder struct {
	baseTopic string
	orig      OrderPayload
	cloid     string
	filledQty float64 // cumulative filled qty from userFills trade messages
	// pendingFilled is set when either processFill (orderUpdates reports
	// OrderStatusFilled) or the synchronous placeOrder REST response
	// (result.Status == "filled", for a market/aggressive-IOC order) learns
	// the order is done before processUserFill's userFills-driven filledQty
	// has caught up to orig.Qty. Neither of those sources carries the fee —
	// only accumulated userFills messages do — so the terminal "filled"
	// publish must wait for processUserFill to catch up; see the comment on
	// OrderStatusFilled in processFill and on the placeOrder "filled" branch.
	pendingFilled bool
	// pendingAvgPx carries the average fill price from a synchronous
	// placeOrder "filled" REST response through to the deferred publish in
	// processUserFill, which otherwise has no average-price source of its
	// own (WS orderUpdates doesn't report one in this codebase's WsBasicOrder).
	pendingAvgPx float64
}

// newCloid generates a random Hyperliquid-compatible client order ID:
// "0x" + 32 hex chars (16 random bytes).
func newCloid() string {
	b := make([]byte, 16)
	rand.Read(b)
	return "0x" + hex.EncodeToString(b)
}

// orderManager routes incoming Quantbook order envelopes to Hyperliquid and fans
// WS fill updates back to the Quantbook server.
type orderManager struct {
	cfg          *Config
	pk           *ecdsa.PrivateKey
	wallet       string                // hex wallet address for HL /info queries
	vaultAddr    string                // vault/account address for signing; "" = sign for own wallet
	accountID    string                // Quantbook account_id stamped on all outbound order envelopes
	assets       map[string]int        // HL coin → 0-based asset index
	coins        map[string]string     // Quantbook symbol → HL coin (e.g. "BTC-USDC" → "BTC")
	coinToSymbol map[string]string     // HL coin → Quantbook symbol (reverse of coins), for fee attribution independent of order tracking
	booksByCoin  map[string]*bookStore // HL coin → latest L2 book (for IOC pricing)
	feeCh        chan<- feeDelta       // real-fee deltas fanned to this account's runPositionPublisher; nil-safe
	send         chan<- *Envelope

	quantbookMap sync.Map // Quantbook order_id (string) → HL OID (int64)
	oidMap   sync.Map // HL OID (int64)           → *activeOrder
	cloidMap sync.Map // cloid (string)           → *activeOrder (pre-registered before REST)

	// positions is this account's last-known signed position per symbol
	// (positive = long, negative = short, 0 = flat). Written by
	// runPositionPublisher via a pointer to this same field (see main.go,
	// &mgr.positions) since runPositionPublisher is a free function running in
	// its own goroutine, not a method on orderManager. Read synchronously by
	// checkReduceOnly before a reduce_only order is ever relayed to the exchange.
	positions sync.Map
}

func newOrderManager(
	cfg *Config,
	pk *ecdsa.PrivateKey,
	wallet string,
	vaultAddr string,
	accountID string,
	assets map[string]int,
	booksByCoin map[string]*bookStore,
	feeCh chan<- feeDelta,
	send chan<- *Envelope,
) *orderManager {
	coins := make(map[string]string, len(cfg.Symbols))
	coinToSymbol := make(map[string]string, len(cfg.Symbols))
	for _, s := range cfg.Symbols {
		coins[s.Symbol] = s.Coin
		coinToSymbol[s.Coin] = s.Symbol
	}
	return &orderManager{
		cfg:          cfg,
		pk:           pk,
		wallet:       wallet,
		vaultAddr:    vaultAddr,
		accountID:    accountID,
		assets:       assets,
		coins:        coins,
		coinToSymbol: coinToSymbol,
		booksByCoin:  booksByCoin,
		feeCh:        feeCh,
		send:         send,
	}
}

// run reads from orders until ctx is cancelled.
func (m *orderManager) run(ctx context.Context, orders <-chan *Envelope) {
	for {
		select {
		case <-ctx.Done():
			return
		case env, ok := <-orders:
			if !ok {
				return
			}
			m.handle(ctx, env)
		}
	}
}

func (m *orderManager) handle(ctx context.Context, env *Envelope) {
	var p OrderPayload
	if err := json.Unmarshal(env.Payload, &p); err != nil {
		return
	}
	if p.AccountID == "" {
		p.AccountID = m.accountID
	}

	// Sync request: query HL for current order status and publish result.
	if strings.HasSuffix(env.Topic, ".sync") {
		baseTopic := strings.TrimSuffix(env.Topic, ".sync")
		orderRef, _ := p.Meta["cloid"].(string)
		go m.syncOrder(ctx, baseTopic, p, orderRef)
		return
	}

	// Cancel request, or a TTL-expiry notification fired by the hub on the
	// separate "expiry.<venue>.<route>.<symbol>" namespace (kept apart from
	// "order.<venue>.<route>.<symbol>" so only venue adapters — not UI
	// clients already subscribed to the order topic — ever receive it) for
	// venues (like HL) with no native good-til-date order type — both
	// resolve to the same "cancel this order on the exchange" action.
	if strings.HasSuffix(env.Topic, ".cancel") || strings.HasPrefix(env.Topic, "expiry.") {
		action, requestedBy := "cancel", "user"
		baseTopic := strings.TrimSuffix(env.Topic, ".cancel")
		if strings.HasPrefix(env.Topic, "expiry.") {
			action, requestedBy = "expiry", "ttl"
			baseTopic = "order." + strings.TrimPrefix(env.Topic, "expiry.")
		}
		v, ok := m.quantbookMap.Load(p.OrderID)
		if !ok {
			log.Printf("hl: %s for unknown order %s", action, p.OrderID)
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, map[string]any{
				"action":  action,
				"message": "order not tracked — may have filled or service restarted",
				"source":  "hl",
			}))
			return
		}
		oid := v.(int64)
		coin, assetIdx, ok := m.lookupSymbol(p.Symbol)
		if !ok {
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, map[string]any{
				"action":  action,
				"message": "unknown symbol: " + p.Symbol,
				"source":  "hl",
			}))
			return
		}
		_ = coin
		// Signal intent before the REST call so a restart between here and
		// confirmation lands on a recoverable state.
		if av, ok := m.oidMap.Load(oid); ok {
			sendOrderEnv(ctx, m.send, m.buildRelaying(baseTopic, av.(*activeOrder).orig, map[string]any{
				"action":       action,
				"venue_oid":    oid,
				"requested_by": requestedBy,
			}))
		}
		if err := cancelOrder(ctx, m.cfg, m.pk, m.vaultAddr, assetIdx, oid); err != nil {
			log.Printf("hl: %s order %s (oid=%d): %v", action, p.OrderID, oid, err)
			if av, ok := m.oidMap.Load(oid); ok {
				sendOrderEnv(ctx, m.send, m.buildException(baseTopic, av.(*activeOrder).orig, map[string]any{
					"action":    action,
					"message":   err.Error(),
					"venue_oid": oid,
					"source":    "hl",
				}))
			}
			return
		}
		log.Printf("hl: %s sent order=%s oid=%d", action, p.OrderID, oid)
		// Publish cancelled immediately on REST success so a WS reconnect
		// between here and the orderUpdates event doesn't leave the order open.
		if av, ok := m.oidMap.Load(oid); ok {
			ao := av.(*activeOrder)
			m.oidMap.Delete(oid)
			m.quantbookMap.Delete(p.OrderID)
			m.cloidMap.Delete(ao.cloid)
			sendOrderEnv(ctx, m.send, m.buildUpdate(baseTopic, ao.orig, "cancelled", ao.orig.Qty, 0))
		}
		return
	}

	// Reprice request: amend the resting order to a new price.
	if strings.HasSuffix(env.Topic, ".reprice") {
		baseTopic := strings.TrimSuffix(env.Topic, ".reprice")
		v, ok := m.quantbookMap.Load(p.OrderID)
		if !ok {
			log.Printf("hl: reprice for unknown order %s", p.OrderID)
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, map[string]any{
				"action":  "reprice",
				"message": "order not tracked — may have filled or service restarted",
				"source":  "hl",
			}))
			return
		}
		oid := v.(int64)
		_, assetIdx, ok := m.lookupSymbol(p.Symbol)
		if !ok {
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, map[string]any{
				"action":  "reprice",
				"message": "unknown symbol: " + p.Symbol,
				"source":  "hl",
			}))
			return
		}
		av, ok := m.oidMap.Load(oid)
		if !ok {
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, map[string]any{
				"action":  "reprice",
				"message": "active order not found — may have filled",
				"source":  "hl",
			}))
			return
		}
		ao := av.(*activeOrder)
		newPriceRaw, _ := p.Meta["new_price"]
		newPrice, ok := newPriceRaw.(float64)
		if !ok || newPrice <= 0 {
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, ao.orig, map[string]any{
				"action":  "reprice",
				"message": "missing or invalid new_price in meta",
				"source":  "hl",
			}))
			return
		}
		sendOrderEnv(ctx, m.send, m.buildRelaying(baseTopic, ao.orig, map[string]any{
			"action":    "reprice",
			"venue_oid": oid,
		}))
		// Evict both oidMap and cloidMap before the REST call so that a WS cancel
		// arriving in-flight (for the old OID, which HL cancels internally) is
		// dropped by processFill rather than published as a spurious cancelled
		// envelope. The cloidMap fallback in processFill would otherwise find the
		// entry via the original cloid and re-publish it. Restored on failure.
		m.oidMap.Delete(oid)
		m.cloidMap.Delete(ao.cloid)
		newOid, err := modifyOrder(ctx, m.cfg, m.pk, m.vaultAddr, assetIdx, oid, ao.orig.Side == "buy", newPrice, ao.orig.Qty, ao.orig.ReduceOnly, ao.orig.PostOnly)
		if err != nil {
			m.oidMap.Store(oid, ao)
			m.cloidMap.Store(ao.cloid, ao)
			log.Printf("hl: reprice order %s (oid=%d): %v", p.OrderID, oid, err)
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, ao.orig, map[string]any{
				"action":    "reprice",
				"message":   err.Error(),
				"venue_oid": oid,
				"source":    "hl",
			}))
			return
		}
		m.oidMap.Store(newOid, ao)
		m.quantbookMap.Store(p.OrderID, newOid)
		log.Printf("hl: repriced order=%s oid=%d→%d new_price=%g", p.OrderID, oid, newOid, newPrice)
		ao.orig.Price = newPrice
		updated := ao.orig
		sendOrderEnv(ctx, m.send, m.buildUpdate(baseTopic, updated, "open", updated.Qty, 0, map[string]any{
			"action":    "reprice",
			"venue_oid": newOid,
		}))
		return
	}

	// Resize request: amend the resting order to a new size.
	if strings.HasSuffix(env.Topic, ".resize") {
		baseTopic := strings.TrimSuffix(env.Topic, ".resize")
		v, ok := m.quantbookMap.Load(p.OrderID)
		if !ok {
			log.Printf("hl: resize for unknown order %s", p.OrderID)
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, map[string]any{
				"action":  "resize",
				"message": "order not tracked — may have filled or service restarted",
				"source":  "hl",
			}))
			return
		}
		oid := v.(int64)
		_, assetIdx, ok := m.lookupSymbol(p.Symbol)
		if !ok {
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, map[string]any{
				"action":  "resize",
				"message": "unknown symbol: " + p.Symbol,
				"source":  "hl",
			}))
			return
		}
		av, ok := m.oidMap.Load(oid)
		if !ok {
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, p, map[string]any{
				"action":  "resize",
				"message": "active order not found — may have filled",
				"source":  "hl",
			}))
			return
		}
		ao := av.(*activeOrder)
		newQtyRaw, _ := p.Meta["new_qty"]
		newQty, ok := newQtyRaw.(float64)
		if !ok || newQty <= 0 {
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, ao.orig, map[string]any{
				"action":  "resize",
				"message": "missing or invalid new_qty in meta",
				"source":  "hl",
			}))
			return
		}
		sendOrderEnv(ctx, m.send, m.buildRelaying(baseTopic, ao.orig, map[string]any{
			"action":    "resize",
			"venue_oid": oid,
		}))
		// Evict both oidMap and cloidMap before the REST call so that a WS cancel
		// arriving in-flight (for the old OID, which HL cancels internally) is
		// dropped by processFill rather than published as a spurious cancelled
		// envelope. The cloidMap fallback in processFill would otherwise find the
		// entry via the original cloid and re-publish it. Restored on failure.
		m.oidMap.Delete(oid)
		m.cloidMap.Delete(ao.cloid)
		newOid, err := modifyOrder(ctx, m.cfg, m.pk, m.vaultAddr, assetIdx, oid, ao.orig.Side == "buy", ao.orig.Price, newQty, ao.orig.ReduceOnly, ao.orig.PostOnly)
		if err != nil {
			m.oidMap.Store(oid, ao)
			m.cloidMap.Store(ao.cloid, ao)
			log.Printf("hl: resize order %s (oid=%d): %v", p.OrderID, oid, err)
			sendOrderEnv(ctx, m.send, m.buildException(baseTopic, ao.orig, map[string]any{
				"action":    "resize",
				"message":   err.Error(),
				"venue_oid": oid,
				"source":    "hl",
			}))
			return
		}
		m.oidMap.Store(newOid, ao)
		m.quantbookMap.Store(p.OrderID, newOid)
		log.Printf("hl: resized order=%s oid=%d→%d new_qty=%g", p.OrderID, oid, newOid, newQty)
		ao.orig.Qty = newQty
		updated := ao.orig
		sendOrderEnv(ctx, m.send, m.buildUpdate(baseTopic, updated, "open", updated.Qty, 0, map[string]any{
			"action":    "resize",
			"venue_oid": newOid,
		}))
		return
	}

	// Ignore anything that isn't a fresh "new" order (e.g. our own fill fan-outs).
	if p.Status != "new" {
		return
	}

	if msg := m.checkReduceOnly(p); msg != "" {
		sendOrderEnv(ctx, m.send, m.buildException(env.Topic, p, map[string]any{
			"action": "place", "message": msg, "source": "hl",
		}))
		return
	}

	coin, assetIdx, ok := m.lookupSymbol(p.Symbol)
	if !ok {
		log.Printf("hl: unknown symbol %q", p.Symbol)
		sendOrderEnv(ctx, m.send, m.buildException(env.Topic, p, map[string]any{
			"action":  "place",
			"message": "unknown symbol: " + p.Symbol,
			"source":  "hl",
		}))
		return
	}

	var lastBook *L2Book
	if bs, ok := m.booksByCoin[coin]; ok {
		lastBook = bs.load()
	}

	// Pre-register by cloid BEFORE the REST call. If the order fills
	// immediately, the WS orderUpdates event can arrive while placeOrder
	// is still blocked waiting for the HTTP response. Without this, the
	// fill event would be silently dropped and the order would stay "new".
	cloid := newCloid()
	ao := &activeOrder{baseTopic: env.Topic, orig: p, cloid: cloid}
	m.cloidMap.Store(cloid, ao)

	// Signal intent before the REST call.
	sendOrderEnv(ctx, m.send, m.buildRelaying(env.Topic, p, map[string]any{
		"action": "place",
		"cloid":  cloid,
	}))

	req := OrderRequest{
		Coin:       coin,
		IsBuy:      p.Side == "buy",
		Price:      p.Price,
		Size:       p.Qty,
		Cloid:      &cloid,
		ReduceOnly: p.ReduceOnly,
		PostOnly:   p.PostOnly,
	}

	result, err := placeOrder(ctx, m.cfg, m.pk, m.vaultAddr, assetIdx, req, lastBook)
	if err != nil {
		m.cloidMap.Delete(cloid)
		log.Printf("hl: place order %s: %v", p.OrderID, err)
		sendOrderEnv(ctx, m.send, m.buildException(env.Topic, p, map[string]any{
			"action":  "place",
			"message": err.Error(),
			"source":  "hl",
		}))
		return
	}
	log.Printf("hl: placed order=%s oid=%d status=%s", p.OrderID, result.Oid, result.Status)

	m.quantbookMap.Store(p.OrderID, result.Oid)
	m.oidMap.Store(result.Oid, ao)

	if result.Status == "filled" {
		// Immediately-filled (market or aggressive limit). Do NOT publish
		// "filled" here: p is the raw incoming order payload and never
		// carries a fee, and HL's userFills WS push (the only source of the
		// real fee) has not necessarily arrived yet at this point — this
		// REST call can return before or simultaneously with it. Publishing
		// now would permanently ship a zero-fee envelope, since nothing
		// re-publishes an already-durable "filled" event later. Defer to
		// processUserFill instead, which finishes the job (evict + publish)
		// once its WS-driven filledQty reaches Qty, carrying the complete
		// fee — the same pendingFilled coordination used for the WS-only
		// race between orderUpdates and userFills (see processFill).
		if _, wasPresent := m.cloidMap.Load(cloid); wasPresent {
			ao.pendingFilled = true
			ao.pendingAvgPx = result.AvgPx
		} else {
			// WS's own fill handling already ran first (evicted cloidMap)
			// and already published "filled" with the correct fee via
			// processUserFill — nothing to publish here. Still clean up the
			// oidMap/quantbookMap entries stored just above, which WS couldn't
			// have known about since they didn't exist yet when it ran.
			m.oidMap.Delete(result.Oid)
			m.quantbookMap.Delete(p.OrderID)
		}
	} else {
		// result.Status == "resting": advance from "relaying" to "open" immediately.
		// HL's WS orderUpdates does not send an initial open confirmation on placement,
		// so we publish it here from the REST response rather than waiting for WS.
		// cloid is stored in meta so the UI can include it in sync requests after a restart.
		//
		// Guard: processFill deletes cloidMap before publishing "filled". If the entry
		// is gone, a WS fill beat the REST response — skip "open" to avoid overwriting
		// "filled" in the UI (the UI's timestamp-based merge would pick the later event).
		if _, ok := m.cloidMap.Load(cloid); !ok {
			m.oidMap.Delete(result.Oid)
			m.quantbookMap.Delete(p.OrderID)
			return
		}
		sendOrderEnv(ctx, m.send, m.buildUpdate(env.Topic, p, "open", p.Qty, 0, map[string]any{
			"cloid": cloid,
		}))
	}
}

// lookupSymbol maps a Quantbook symbol to the HL coin name and asset index.
func (m *orderManager) lookupSymbol(symbol string) (coin string, assetIdx int, ok bool) {
	coin, ok = m.coins[symbol]
	if !ok {
		return "", 0, false
	}
	assetIdx, ok = m.assets[coin]
	return coin, assetIdx, ok
}

// runFillListener reads WS order status updates and trade fills from HL and
// publishes Quantbook lifecycle envelopes. Both feeds are drained from this single
// goroutine so concurrent updates to the same activeOrder (e.g. filledQty)
// never race.
func (m *orderManager) runFillListener(ctx context.Context, orderCh <-chan []WsOrder, userFillCh <-chan []WsFill) {
	for {
		select {
		case <-ctx.Done():
			return
		case batch, ok := <-orderCh:
			if !ok {
				return
			}
			for _, wo := range batch {
				m.processFill(ctx, wo)
			}
		case batch, ok := <-userFillCh:
			if !ok {
				return
			}
			for _, f := range batch {
				m.processUserFill(ctx, f)
			}
		}
	}
}

func (m *orderManager) processFill(ctx context.Context, wo WsOrder) {
	v, ok := m.oidMap.Load(wo.Order.Oid)
	if !ok {
		// Race: WS arrived before placeOrder returned and populated oidMap.
		// Fall back to cloidMap which was pre-registered before the REST call.
		if wo.Order.Cloid == nil {
			log.Printf("hl: orderUpdates oid=%d status=%s: not in oidMap, no cloid — skipping", wo.Order.Oid, wo.Status)
			return
		}
		v, ok = m.cloidMap.Load(*wo.Order.Cloid)
		if !ok {
			return // not our order
		}
		// Populate oidMap so partial-fill events after this can use the fast path.
		m.oidMap.Store(wo.Order.Oid, v)
	}
	ao := v.(*activeOrder)

	remainSz, _ := strconv.ParseFloat(wo.Order.Sz, 64)

	switch wo.Status {
	case OrderStatusOpen:
		// No action: orderUpdates does not reliably re-push a reduced sz on
		// partial fills, only on status transitions. Partial-fill size updates
		// come from processUserFill via the userFills WS channel instead.

	case OrderStatusFilled:
		if ao.filledQty < ao.orig.Qty {
			// orderUpdates ("filled") and userFills (the trade carrying this
			// fill's fee) are independent WS pushes with no ordering
			// guarantee — this status can arrive before the userFills
			// message(s) that make up the fill. Publishing "filled" now
			// would ship an envelope with an incomplete Fee, and since
			// oidMap is the only place tracking accumulated fee, evicting it
			// here would make that fee unrecoverable once the trailing
			// userFills message arrives. Defer eviction + publish to
			// processUserFill, which does both once filledQty catches up.
			ao.pendingFilled = true
			return
		}
		m.oidMap.Delete(wo.Order.Oid)
		m.quantbookMap.Delete(ao.orig.OrderID)
		m.cloidMap.Delete(ao.cloid)
		log.Printf("hl: fill order=%s oid=%d", ao.orig.OrderID, wo.Order.Oid)
		sendOrderEnv(ctx, m.send, m.buildUpdate(ao.baseTopic, ao.orig, "filled", ao.orig.Qty, 0))

	case OrderStatusCanceled, OrderStatusMarginCanceled:
		m.oidMap.Delete(wo.Order.Oid)
		m.quantbookMap.Delete(ao.orig.OrderID)
		m.cloidMap.Delete(ao.cloid)
		sendOrderEnv(ctx, m.send, m.buildUpdate(ao.baseTopic, ao.orig, "cancelled", remainSz, 0))

	default:
		// triggered, rejected, etc. — ignore
	}
}

// processUserFill handles one trade execution from the userFills WS channel,
// accumulating the order's cumulative filled size and publishing a "partial"
// lifecycle event. This is the authoritative source for partial-fill progress
// — see the comment on OrderStatusOpen in processFill.
func (m *orderManager) processUserFill(ctx context.Context, f WsFill) {
	// Forward the real-fee delta to the position-ledger channel unconditionally,
	// keyed off the fill's own Coin field rather than the tracked order below.
	// orderCh ("filled" status, which evicts oidMap in processFill) and
	// userFillCh (this fill, carrying the fee) are two independent HL WS
	// pushes with no ordering guarantee — for a market order they typically
	// arrive back-to-back, so gating fee attribution on the order still being
	// in oidMap silently drops the fee whenever the "filled" event happens to
	// be processed first.
	if fee, err := strconv.ParseFloat(f.Fee, 64); err == nil && fee != 0 && m.feeCh != nil {
		if symbol, ok := m.coinToSymbol[f.Coin]; ok {
			select {
			case m.feeCh <- feeDelta{symbol: symbol, delta: fee}:
			case <-ctx.Done():
			}
		}
	}

	v, ok := m.oidMap.Load(f.Oid)
	if !ok {
		return // not a currently tracked order (unknown, or already terminal)
	}
	ao := v.(*activeOrder)

	sz, _ := strconv.ParseFloat(f.Sz, 64)
	if sz <= 0 {
		return
	}
	ao.filledQty += sz
	if fee, err := strconv.ParseFloat(f.Fee, 64); err == nil {
		ao.orig.Fee += fee
	}
	if f.FeeToken != "" {
		ao.orig.FeeAsset = f.FeeToken
	}
	if ao.filledQty >= ao.orig.Qty {
		// Fully filled. Normally the terminal "filled" event is published
		// from OrderStatusFilled in processFill, or from the synchronous
		// placeOrder REST response — but if either of those already ran
		// first and deferred (see pendingFilled), this is the last piece of
		// fee data they were waiting on, so publish here instead so the
		// envelope carries the complete accumulated Fee. pendingAvgPx
		// carries the REST-reported average price through when the deferral
		// came from placeOrder; it's 0 (no-op) when it came from processFill.
		if ao.pendingFilled {
			m.oidMap.Delete(f.Oid)
			m.quantbookMap.Delete(ao.orig.OrderID)
			m.cloidMap.Delete(ao.cloid)
			log.Printf("hl: fill order=%s oid=%d", ao.orig.OrderID, f.Oid)
			sendOrderEnv(ctx, m.send, m.buildUpdate(ao.baseTopic, ao.orig, "filled", ao.orig.Qty, ao.pendingAvgPx))
		}
		return
	}
	log.Printf("hl: partial fill order=%s oid=%d filled=%g/%g", ao.orig.OrderID, f.Oid, ao.filledQty, ao.orig.Qty)
	sendOrderEnv(ctx, m.send, m.buildUpdate(ao.baseTopic, ao.orig, "partial", ao.filledQty, 0))
}

// buildUpdate constructs a durable order-lifecycle envelope.
// qty is the qty relevant to this event (partial amount, full size, or remaining).
// avgPx is the average fill price (0 if unknown).
// An optional meta map may be passed as the last argument.
func (m *orderManager) buildUpdate(baseTopic string, orig OrderPayload, status string, qty, avgPx float64, meta ...map[string]any) *Envelope {
	p := orig
	p.Status = status
	p.Qty = qty
	p.OrigQty = orig.Qty
	if avgPx > 0 {
		p.Price = avgPx
	}
	if len(meta) > 0 {
		p.Meta = meta[0]
	}

	switch status {
	case "open":
		p.FilledQty = 0
		p.LeavesQty = 0
	case "partial":
		p.FilledQty = qty
		p.LeavesQty = orig.Qty - qty
	case "filled":
		p.FilledQty = orig.Qty
		p.LeavesQty = 0
	case "cancelled":
		p.FilledQty = orig.Qty - qty
		p.LeavesQty = qty
	}

	suffix := "filled"
	switch status {
	case "cancelled":
		suffix = "cancelled"
	case "open":
		suffix = "open"
	}

	payload, _ := json.Marshal(p)
	return &Envelope{
		ID:      xid.New().String(),
		Type:    TypeOrder,
		Version: "1.1",
		TS:      time.Now().UnixNano(),
		Source:  m.cfg.Name,
		Topic:   baseTopic + "." + suffix,
		Durable: true,
		Payload: json.RawMessage(payload),
	}
}

// buildRelaying constructs a durable "relaying" envelope published just before
// a REST call fires. meta must contain at least "action" ("place" or "cancel")
// plus any venue-specific fields useful for recovery (cloid, hl_oid, …).
func (m *orderManager) buildRelaying(baseTopic string, orig OrderPayload, meta map[string]any) *Envelope {
	p := orig
	p.Status = "relaying"
	p.OrigQty = orig.Qty
	p.Meta = meta
	payload, _ := json.Marshal(p)
	return &Envelope{
		ID:      xid.New().String(),
		Type:    TypeOrder,
		Version: "1.1",
		TS:      time.Now().UnixNano(),
		Source:  m.cfg.Name,
		Topic:   baseTopic + ".relaying",
		Durable: true,
		Payload: json.RawMessage(payload),
	}
}

// buildException constructs a durable "exception" envelope for transitions that
// failed (REST error, unknown order, unrecognised symbol, etc.). The order's
// last confirmed status is unchanged on the exchange; meta carries the reason.
func (m *orderManager) buildException(baseTopic string, orig OrderPayload, meta map[string]any) *Envelope {
	p := orig
	p.Status = "exception"
	p.OrigQty = orig.Qty
	p.Meta = meta
	payload, _ := json.Marshal(p)
	return &Envelope{
		ID:      xid.New().String(),
		Type:    TypeOrder,
		Version: "1.1",
		TS:      time.Now().UnixNano(),
		Source:  m.cfg.Name,
		Topic:   baseTopic + ".exception",
		Durable: true,
		Payload: json.RawMessage(payload),
	}
}

// signedQty converts a PositionPayload's side/size into a single signed
// value (positive = long, negative = short, 0 = flat) for storage in
// orderManager.positions.
func signedQty(side string, size float64) float64 {
	switch side {
	case "short":
		return -size
	case "flat":
		return 0
	default:
		return size
	}
}

// checkReduceOnly returns a rejection message if p is a reduce_only order
// this account's last-known position can't support (flat, or the wrong
// side) — "" means proceed. Best-effort: relies on the last position
// snapshot received over the WS feed, which can lag the exchange's true
// state by up to one update cycle. Deliberately fails open (returns "")
// when the symbol has no entry at all — e.g. right after connector startup,
// before the first position snapshot arrives — since rejecting a
// legitimately valid reduce_only order in that narrow window would be a
// regression; the exchange still enforces reduce_only on its own as a
// backstop either way.
func (m *orderManager) checkReduceOnly(p OrderPayload) string {
	if !p.ReduceOnly {
		return ""
	}
	v, ok := m.positions.Load(p.Symbol)
	if !ok {
		return ""
	}
	qty := v.(float64)
	switch {
	case qty == 0:
		return fmt.Sprintf("reduce_only rejected: no open position on %s to reduce", p.Symbol)
	case p.Side == "sell" && qty < 0:
		return fmt.Sprintf("reduce_only rejected: position on %s is already short, a sell would increase it", p.Symbol)
	case p.Side == "buy" && qty > 0:
		return fmt.Sprintf("reduce_only rejected: position on %s is already long, a buy would increase it", p.Symbol)
	}
	return ""
}

// syncOrder queries HL's /info endpoint for the current order status and
// publishes the corresponding lifecycle event. Runs in its own goroutine.
func (m *orderManager) syncOrder(ctx context.Context, baseTopic string, syncPayload OrderPayload, orderRef string) {
	// Determine what to query and the canonical orig for publishing events.
	// Prefer in-memory maps (authoritative when the service hasn't restarted);
	// fall back to the payload sent by the UI (which comes from durable storage).
	orig := syncPayload
	orig.Status = "new"

	var queryOid any
	if v, ok := m.quantbookMap.Load(syncPayload.OrderID); ok {
		oid := v.(int64)
		queryOid = oid
		if av, ok := m.oidMap.Load(oid); ok {
			orig = av.(*activeOrder).orig
		}
	} else if orderRef != "" {
		queryOid = orderRef
	} else {
		sendOrderEnv(ctx, m.send, m.buildException(baseTopic, orig, map[string]any{
			"action":  "sync",
			"message": "order not tracked and no cloid available — restart may have cleared state",
			"source":  "hl",
		}))
		return
	}

	log.Printf("hl: sync query order=%s wallet=%s oid=%v", syncPayload.OrderID, m.wallet, queryOid)
	result, err := queryOrderStatus(ctx, m.cfg.HLRestURL, m.wallet, queryOid)
	if err != nil {
		sendOrderEnv(ctx, m.send, m.buildException(baseTopic, orig, map[string]any{
			"action":  "sync",
			"message": err.Error(),
			"source":  "hl",
		}))
		return
	}
	log.Printf("hl: sync order=%s status=%s", syncPayload.OrderID, result.Status)
	m.resolveVenueOrder(ctx, baseTopic, orig, orderRef, result, "sync")
}

// resolveVenueOrder applies HL's ground truth for one order — shared between
// the manual ".sync" request path (syncOrder: one order queried on demand,
// in direct response to a user action) and reconciliation's fallback path
// (reconcileOpenOrders, reconcile.go: called only for orders NOT found in
// the bulk openOrders snapshot, since that snapshot already gives a direct,
// query-free answer for anything still genuinely resting).
//
// trigger labels which path called this ("sync" or "reconcile") and is
// stamped as "action" into exception meta (alongside the existing, unrelated
// "source": "hl" venue-identifier field this file already stamps on every
// exception) and as "source" into successful terminal-update meta — new for
// this cycle; syncOrder's filled/cancelled branches previously carried no
// meta at all. It also gates one behavioral difference: on the "open"
// outcome, "sync" always publishes a fresh confirmation back (the user
// clicked Sync and expects a response), while "reconcile" only re-registers
// the in-memory tracking maps silently — Quantbook's own state is already
// "open" for every order reconcileOpenOrders resolves this way, so
// publishing there too would mint a redundant seq entry into the order's
// history on every single service restart.
func (m *orderManager) resolveVenueOrder(ctx context.Context, baseTopic string, orig OrderPayload, cloid string, result orderStatusResult, trigger string) {
	switch result.Status {
	case "open":
		// Re-register tracking maps — after a restart these are empty even
		// though the order is confirmed still live on the exchange, so a
		// subsequent cancel/reprice/resize must not fail as "not tracked".
		if result.Oid != 0 {
			ao := &activeOrder{baseTopic: baseTopic, orig: orig, cloid: cloid}
			m.quantbookMap.Store(orig.OrderID, result.Oid)
			m.oidMap.Store(result.Oid, ao)
			if cloid != "" {
				m.cloidMap.Store(cloid, ao)
			}
		}
		if trigger == "sync" {
			sendOrderEnv(ctx, m.send, m.buildUpdate(baseTopic, orig, "open", orig.Qty, 0, map[string]any{
				"cloid": cloid, "source": trigger,
			}))
		}
	case "filled":
		if v, ok := m.quantbookMap.LoadAndDelete(orig.OrderID); ok {
			oid := v.(int64)
			if av, ok := m.oidMap.LoadAndDelete(oid); ok {
				m.cloidMap.Delete(av.(*activeOrder).cloid)
			}
		}
		sendOrderEnv(ctx, m.send, m.buildUpdate(baseTopic, orig, "filled", orig.Qty, 0, map[string]any{"source": trigger}))
	case "canceled", "marginCanceled":
		if v, ok := m.quantbookMap.LoadAndDelete(orig.OrderID); ok {
			oid := v.(int64)
			if av, ok := m.oidMap.LoadAndDelete(oid); ok {
				m.cloidMap.Delete(av.(*activeOrder).cloid)
			}
		}
		sendOrderEnv(ctx, m.send, m.buildUpdate(baseTopic, orig, "cancelled", orig.Qty, 0, map[string]any{"source": trigger}))
	case "unknownOid":
		sendOrderEnv(ctx, m.send, m.buildException(baseTopic, orig, map[string]any{
			"action":  trigger,
			"message": "order not found on exchange",
			"source":  "hl",
		}))
	default: // "rejected", "triggered", etc.
		sendOrderEnv(ctx, m.send, m.buildException(baseTopic, orig, map[string]any{
			"action":  trigger,
			"message": "unexpected status: " + result.Status,
			"source":  "hl",
		}))
	}
}

// sendOrderEnv delivers a durable order lifecycle envelope without dropping.
// Unlike sendEnv (which silently drops when the channel is full — acceptable
// for ephemeral market data), order events must never be lost, so this blocks
// until space is available or ctx is cancelled.
func sendOrderEnv(ctx context.Context, ch chan<- *Envelope, env *Envelope) {
	select {
	case ch <- env:
	case <-ctx.Done():
	}
}
