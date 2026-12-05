package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	hlPingInterval = 50 * time.Second
	hlReadTimeout  = 90 * time.Second
)

// venueStatusRepublishInterval is how often the current venue-WS status is
// re-published even without a transition, so a browser tab that (re)connects
// mid-outage converges on the true state quickly instead of waiting
// indefinitely for the next connect/disconnect edge.
const venueStatusRepublishInterval = 10 * time.Second

// orderUpdatesSub pairs a wallet address with its fill update channel.
type orderUpdatesSub struct {
	wallet string
	ch     chan<- []WsOrder
}

// userFillsSub pairs a wallet address with its trade-fill update channel.
type userFillsSub struct {
	wallet string
	ch     chan<- []WsFill
}

// positionSub pairs a wallet address with its webData2 update channel.
type positionSub struct {
	wallet string
	ch     chan<- WsWebData2
}

// spotSub pairs a wallet address with its spotState update channel.
type spotSub struct {
	wallet string
	ch     chan<- WsSpotState
}

// hlWS manages the Hyperliquid WebSocket connection with automatic reconnect.
// Callers register subscriptions before calling run; subscriptions are replayed
// on every reconnect.
type hlWS struct {
	cfg  *Config
	send chan<- *Envelope

	// subscriptions registered before run (immutable after that)
	l2BookChs    map[string]chan<- L2Book // coin → output channel
	orderSubs    []orderUpdatesSub        // one entry per account
	fillSubs     []userFillsSub           // one entry per account
	positionSubs []positionSub            // one entry per account
	spotSubs     []spotSub                // one entry per account

	writeMu sync.Mutex
	conn    *websocket.Conn

	statusMu    sync.Mutex
	status      string
	statusSince int64
}

func newHLWS(cfg *Config, send chan<- *Envelope) *hlWS {
	return &hlWS{
		cfg:       cfg,
		send:      send,
		l2BookChs: make(map[string]chan<- L2Book),
	}
}

// publishStatus reports a venue-WS status transition on
// changes.service.<venue>.venue_status (see NewVenueStatusEvent).
// A no-op if status hasn't actually changed, so a stuck reconnect loop
// doesn't spam the topic.
func (w *hlWS) publishStatus(ctx context.Context, status string) {
	w.statusMu.Lock()
	if w.status == status {
		w.statusMu.Unlock()
		return
	}
	w.status = status
	w.statusSince = time.Now().UnixNano()
	since := w.statusSince
	w.statusMu.Unlock()
	w.sendStatusEnvelope(ctx, status, since)
}

// republishStatus re-sends the current status unconditionally — used by the
// periodic safety-net tick so a client that missed the last transition
// converges without waiting for the next one.
func (w *hlWS) republishStatus(ctx context.Context) {
	w.statusMu.Lock()
	status, since := w.status, w.statusSince
	w.statusMu.Unlock()
	if status == "" {
		return
	}
	w.sendStatusEnvelope(ctx, status, since)
}

func (w *hlWS) sendStatusEnvelope(ctx context.Context, status string, since int64) {
	if w.send == nil {
		return
	}
	env := NewVenueStatusEvent(w.cfg.Name, w.cfg.Venue, status, since)
	sendOrderEnv(ctx, w.send, env)
}

// runStatusRepublisher periodically re-announces the current venue-WS
// status. Blocks until ctx is cancelled.
func (w *hlWS) runStatusRepublisher(ctx context.Context) {
	ticker := time.NewTicker(venueStatusRepublishInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			w.republishStatus(ctx)
		case <-ctx.Done():
			return
		}
	}
}

// subscribeL2Book registers a channel that receives L2Book updates for coin.
// Must be called before run.
func (w *hlWS) subscribeL2Book(coin string, ch chan<- L2Book) {
	w.l2BookChs[coin] = ch
}

// subscribeOrderUpdates registers a per-account fill channel. wallet is used
// to subscribe on HL's WS and to filter incoming orderUpdates messages.
// Must be called before run.
func (w *hlWS) subscribeOrderUpdates(wallet string, ch chan<- []WsOrder) {
	w.orderSubs = append(w.orderSubs, orderUpdatesSub{wallet: wallet, ch: ch})
}

// subscribeUserFills registers a per-account trade-fill channel. wallet is used
// to subscribe on HL's WS and to filter incoming userFills messages. This is the
// authoritative source for partial-fill progress — orderUpdates does not
// reliably re-push a reduced size on each partial execution, only on status
// transitions. Must be called before run.
func (w *hlWS) subscribeUserFills(wallet string, ch chan<- []WsFill) {
	w.fillSubs = append(w.fillSubs, userFillsSub{wallet: wallet, ch: ch})
}

// subscribeWebData2 registers a per-account position channel. wallet is used
// to subscribe on HL's WS and to filter incoming clearinghouseState messages.
// Must be called before run.
func (w *hlWS) subscribeWebData2(wallet string, ch chan<- WsWebData2) {
	w.positionSubs = append(w.positionSubs, positionSub{wallet: wallet, ch: ch})
}

// subscribeSpotState registers a per-account spot-balance channel. wallet is
// used to subscribe on HL's WS and to filter incoming spotState messages.
// Must be called before run.
func (w *hlWS) subscribeSpotState(wallet string, ch chan<- WsSpotState) {
	w.spotSubs = append(w.spotSubs, spotSub{wallet: wallet, ch: ch})
}

// run is the reconnect loop. It blocks until ctx is cancelled.
func (w *hlWS) run(ctx context.Context) {
	w.publishStatus(ctx, VenueStatusReconnecting)
	go w.runStatusRepublisher(ctx)
	backoff := w.cfg.ReconnectBaseMs
	for {
		if ctx.Err() != nil {
			return
		}
		start := time.Now()
		if err := w.hlConnect(ctx); err != nil && ctx.Err() == nil {
			log.Printf("hl_ws: %v — reconnecting in %dms", err, backoff)
			w.publishStatus(ctx, VenueStatusReconnecting)
		}
		if ctx.Err() != nil {
			return
		}
		if time.Since(start) > 10*time.Second {
			backoff = w.cfg.ReconnectBaseMs
		}
		ms := int(float64(backoff) * (0.9 + 0.2*rand.Float64()))
		select {
		case <-time.After(time.Duration(ms) * time.Millisecond):
		case <-ctx.Done():
			return
		}
		backoff = backoff * 2
		if backoff > w.cfg.ReconnectMaxMs {
			backoff = w.cfg.ReconnectMaxMs
		}
	}
}

// hlConnect dials, resubscribes, then runs the read+ping loops until an error.
func (w *hlWS) hlConnect(ctx context.Context) error {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, w.cfg.HLWSURL, nil)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}

	w.writeMu.Lock()
	w.conn = conn
	w.writeMu.Unlock()

	defer func() {
		w.writeMu.Lock()
		w.conn = nil
		w.writeMu.Unlock()
		conn.Close()
	}()

	if err := w.resubscribeAll(); err != nil {
		return fmt.Errorf("resubscribe: %w", err)
	}

	wallets := make([]string, 0, len(w.orderSubs))
	for _, s := range w.orderSubs {
		wallets = append(wallets, s.wallet)
	}
	fillWallets := make([]string, 0, len(w.fillSubs))
	for _, s := range w.fillSubs {
		fillWallets = append(fillWallets, s.wallet)
	}
	posWallets := make([]string, 0, len(w.positionSubs))
	for _, s := range w.positionSubs {
		posWallets = append(posWallets, s.wallet)
	}
	spotWallets := make([]string, 0, len(w.spotSubs))
	for _, s := range w.spotSubs {
		spotWallets = append(spotWallets, s.wallet)
	}
	log.Printf("hl_ws: connected — l2Book=%v orderUpdates=%v userFills=%v clearinghouseState=%v spotState=%v", coinKeys(w.l2BookChs), wallets, fillWallets, posWallets, spotWallets)
	w.publishStatus(ctx, VenueStatusConnected)

	// ping goroutine — closes conn on error so readPump unblocks. Stopped when
	// this connection ends: writeJSON targets w.conn, so a leaked pinger from a
	// previous connection would keep pinging every later one.
	stopPing := make(chan struct{})
	defer close(stopPing)
	go func() {
		ticker := time.NewTicker(hlPingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stopPing:
				return
			case <-ticker.C:
				if err := w.writeJSON(map[string]string{"method": "ping"}); err != nil {
					log.Printf("hl_ws: ping: %v", err)
					conn.Close()
					return
				}
			}
		}
	}()

	// close conn when context is cancelled so readPump unblocks
	go func() {
		<-ctx.Done()
		conn.Close()
	}()

	return w.readPump(ctx, conn)
}

// resubscribeAll sends all registered subscriptions on the current connection.
func (w *hlWS) resubscribeAll() error {
	for coin := range w.l2BookChs {
		msg := map[string]any{
			"method": "subscribe",
			"subscription": map[string]any{
				"type": "l2Book",
				"coin": coin,
			},
		}
		if err := w.writeJSON(msg); err != nil {
			return fmt.Errorf("l2Book %s: %w", coin, err)
		}
	}
	for coin := range w.l2BookChs {
		msg := map[string]any{
			"method": "subscribe",
			"subscription": map[string]any{
				"type": "activeAssetCtx",
				"coin": coin,
			},
		}
		if err := w.writeJSON(msg); err != nil {
			return fmt.Errorf("activeAssetCtx %s: %w", coin, err)
		}
	}
	// Subscribe once per unique wallet — HL sends all matching updates on the
	// same channel regardless of how many subscriptions are registered.
	seen := make(map[string]bool, len(w.orderSubs)+len(w.positionSubs))
	for _, sub := range w.orderSubs {
		if seen[sub.wallet] {
			continue
		}
		seen[sub.wallet] = true
		msg := map[string]any{
			"method": "subscribe",
			"subscription": map[string]any{
				"type": "orderUpdates",
				"user": sub.wallet,
			},
		}
		if err := w.writeJSON(msg); err != nil {
			return fmt.Errorf("orderUpdates %s: %w", sub.wallet, err)
		}
	}
	seenFills := make(map[string]bool, len(w.fillSubs))
	for _, sub := range w.fillSubs {
		if seenFills[sub.wallet] {
			continue
		}
		seenFills[sub.wallet] = true
		msg := map[string]any{
			"method": "subscribe",
			"subscription": map[string]any{
				"type": "userFills",
				"user": sub.wallet,
			},
		}
		if err := w.writeJSON(msg); err != nil {
			return fmt.Errorf("userFills %s: %w", sub.wallet, err)
		}
	}
	seenWD := make(map[string]bool, len(w.positionSubs))
	for _, sub := range w.positionSubs {
		if seenWD[sub.wallet] {
			continue
		}
		seenWD[sub.wallet] = true
		msg := map[string]any{
			"method": "subscribe",
			"subscription": map[string]any{
				"type": "clearinghouseState",
				"user": sub.wallet,
			},
		}
		if err := w.writeJSON(msg); err != nil {
			return fmt.Errorf("clearinghouseState %s: %w", sub.wallet, err)
		}
	}
	seenSpot := make(map[string]bool, len(w.spotSubs))
	for _, sub := range w.spotSubs {
		if seenSpot[sub.wallet] {
			continue
		}
		seenSpot[sub.wallet] = true
		msg := map[string]any{
			"method": "subscribe",
			"subscription": map[string]any{
				"type":              "spotState",
				"user":              sub.wallet,
				"isPortfolioMargin": false,
			},
		}
		if err := w.writeJSON(msg); err != nil {
			return fmt.Errorf("spotState %s: %w", sub.wallet, err)
		}
	}
	return nil
}

// readPump reads messages from conn and dispatches them to registered channels.
func (w *hlWS) readPump(ctx context.Context, conn *websocket.Conn) error {
	for {
		if ctx.Err() != nil {
			return nil
		}
		if err := conn.SetReadDeadline(time.Now().Add(hlReadTimeout)); err != nil {
			return fmt.Errorf("set deadline: %w", err)
		}
		_, data, err := conn.ReadMessage()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("read: %w", err)
		}

		var msg struct {
			Channel string          `json:"channel"`
			Data    json.RawMessage `json:"data"`
			User    string          `json:"user"`
		}
		if err := json.Unmarshal(data, &msg); err != nil {
			continue
		}

		w.dispatch(msg.Channel, msg.Data, msg.User)
	}
}

func (w *hlWS) dispatch(channel string, data json.RawMessage, user string) {
	switch channel {
	case "l2Book":
		var book L2Book
		if err := json.Unmarshal(data, &book); err != nil {
			log.Printf("hl_ws: l2Book parse: %v", err)
			return
		}
		ch, ok := w.l2BookChs[book.Coin]
		if !ok {
			return
		}
		select {
		case ch <- book:
		default:
			// drop stale snapshot — market data is ephemeral
		}

	case "orderUpdates":
		if len(w.orderSubs) == 0 {
			return
		}
		var orders []WsOrder
		if err := json.Unmarshal(data, &orders); err != nil {
			log.Printf("hl_ws: orderUpdates parse: %v", err)
			return
		}
		if len(orders) == 0 {
			return
		}
		for _, sub := range w.orderSubs {
			// HL tags the wallet in the outer frame; skip subs for other wallets.
			// If user is absent (older API), broadcast to all and rely on OID/cloid filtering.
			if user != "" && !strings.EqualFold(sub.wallet, user) {
				continue
			}
			select {
			case sub.ch <- orders:
			default:
			}
		}

	case "userFills":
		if len(w.fillSubs) == 0 {
			return
		}
		var wu WsUserFills
		if err := json.Unmarshal(data, &wu); err != nil {
			log.Printf("hl_ws: userFills parse: %v", err)
			return
		}
		if wu.IsSnapshot || len(wu.Fills) == 0 {
			// Skip the initial fills backlog — only live fills matter for
			// tracking partial progress on orders placed this session.
			return
		}
		for _, sub := range w.fillSubs {
			if wu.User != "" && !strings.EqualFold(sub.wallet, wu.User) {
				continue
			}
			select {
			case sub.ch <- wu.Fills:
			default:
			}
		}

	case "clearinghouseState":
		if len(w.positionSubs) == 0 {
			return
		}
		// data = { "clearinghouseState": { "assetPositions": [...], ... }, "user": "0x...", "dex": ... }
		var wrapper struct {
			ClearinghouseState WsWebData2 `json:"clearinghouseState"`
			User               string     `json:"user"`
		}
		if err := json.Unmarshal(data, &wrapper); err != nil {
			log.Printf("hl_ws: clearinghouseState parse: %v", err)
			return
		}
		wd := wrapper.ClearinghouseState
		for _, sub := range w.positionSubs {
			if wrapper.User != "" && !strings.EqualFold(sub.wallet, wrapper.User) {
				continue
			}
			select {
			case sub.ch <- wd:
			default:
			}
		}

	case "spotState":
		if len(w.spotSubs) == 0 {
			return
		}
		// data = { "spotState": { "balances": [...] }, "user": "0x..." }
		var wrapper struct {
			SpotState WsSpotState `json:"spotState"`
			User      string      `json:"user"`
		}
		if err := json.Unmarshal(data, &wrapper); err != nil {
			log.Printf("hl_ws: spotState parse: %v", err)
			return
		}
		for _, sub := range w.spotSubs {
			if wrapper.User != "" && !strings.EqualFold(sub.wallet, wrapper.User) {
				continue
			}
			select {
			case sub.ch <- wrapper.SpotState:
			default:
			}
		}

	case "pong", "subscriptionResponse":
		// expected, ignore

	default:
		// unknown channel, ignore
	}
}

func (w *hlWS) writeJSON(v any) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	if w.conn == nil {
		return fmt.Errorf("not connected")
	}
	return w.conn.WriteJSON(v)
}

func coinKeys(m map[string]chan<- L2Book) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}
