package main

import (
	"context"
	"flag"
	"log"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	configPath := flag.String("config", defaultConfigPath, "path to hyperliquid config YAML")
	flag.Parse()

	cfg, err := loadConfig(*configPath)
	if err != nil {
		log.Fatalf("hyperliquid: config: %v", err)
	}

	log.Printf("hyperliquid: venue=%s symbols=%d slippage=%.1f%%",
		cfg.Venue, len(cfg.Symbols), cfg.SlippagePct)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Fetch asset indices for all configured symbols.
	assets := make(map[string]int, len(cfg.Symbols))
	for _, sym := range cfg.Symbols {
		idx, err := fetchAssetIndex(ctx, cfg.HLRestURL, sym.Coin)
		if err != nil {
			log.Fatalf("hyperliquid: asset index for %s: %v", sym.Coin, err)
		}
		assets[sym.Coin] = idx
		log.Printf("hyperliquid: %s asset index = %d", sym.Coin, idx)
	}

	// Per-symbol channels and book stores (shared across all accounts).
	type symState struct {
		l2BookCh chan L2Book
		book     *bookStore
	}
	states := make(map[string]symState, len(cfg.Symbols))
	booksByCoin := make(map[string]*bookStore, len(cfg.Symbols))
	for _, sym := range cfg.Symbols {
		ch := make(chan L2Book, 4)
		bs := &bookStore{}
		states[sym.Coin] = symState{l2BookCh: ch, book: bs}
		booksByCoin[sym.Coin] = bs
	}

	// Quantbook server connection.
	conn := newHLConn()

	// Hyperliquid WebSocket client — per-account subscriptions added below.
	hlws := newHLWS(cfg, conn.send)
	for _, sym := range cfg.Symbols {
		hlws.subscribeL2Book(sym.Coin, states[sym.Coin].l2BookCh)
	}

	// Build per-account route sets; populated later by runRoutesManager.
	accountRouteSets := make(map[string]*routeSet)
	// Per-account real-fee-ledger channels — orderManager sends deltas here,
	// runPositionPublisher owns and accumulates the ledger. One per account
	// (never process-global), matching accountRouteSets' scoping, so a
	// multi-account config never cross-contaminates one account's fees into
	// another's ledger.
	accountFeeChs := make(map[string]chan feeDelta)
	// Per-account HL query wallet, needed by the fee-ledger seed to fetch the
	// live current position size that anchors its replay-based reconstruction
	// (see seedFeeLedgerForSymbol).
	accountWallets := make(map[string]string)
	// Per-account orderManager, needed by the startup open-order
	// reconciliation loop below to call reconcileOpenOrders — the other
	// per-account maps above only carry the pieces individual steps
	// (fee-ledger seeding) need, not the manager itself.
	accountManagers := make(map[string]*orderManager)

	// Per-account order managers.
	for _, acct := range cfg.resolvedAccounts() {
		acct := acct

		pk, walletAddr, err := keyFromHex(acct.PrivateKeyHex)
		if err != nil {
			log.Fatalf("hyperliquid: account key: %v", err)
		}

		// effectiveWallet is used for HL queries; signing always uses vaultAddress="".
		effectiveWallet := walletAddr.Hex()
		if acct.AccountAddress != "" {
			effectiveWallet = acct.AccountAddress
			log.Printf("hyperliquid: account_id=%q signing=%s query=%s",
				acct.AccountID, walletAddr.Hex(), effectiveWallet)
		} else {
			log.Printf("hyperliquid: account_id=%q wallet=%s", acct.AccountID, effectiveWallet)
		}

		ordersCh := make(chan *Envelope, 256)
		fillCh := make(chan []WsOrder, 64)
		userFillCh := make(chan []WsFill, 64)
		feeCh := make(chan feeDelta, 64)
		accountFeeChs[acct.AccountID] = feeCh
		accountWallets[acct.AccountID] = effectiveWallet

		conn.addAccountRoute(acct.AccountID, ordersCh)
		hlws.subscribeOrderUpdates(effectiveWallet, fillCh)
		hlws.subscribeUserFills(effectiveWallet, userFillCh)

		mgr := newOrderManager(cfg, pk, effectiveWallet, "", acct.AccountID, assets, booksByCoin, feeCh, conn.send)
		accountManagers[acct.AccountID] = mgr
		go mgr.run(ctx, ordersCh)
		go mgr.runFillListener(ctx, fillCh, userFillCh)

		rs := newRouteSet()
		accountRouteSets[acct.AccountID] = rs
		positionCh := make(chan WsWebData2, 4)
		hlws.subscribeWebData2(effectiveWallet, positionCh)
		spotCh := make(chan WsSpotState, 4)
		hlws.subscribeSpotState(effectiveWallet, spotCh)
		go runPositionPublisher(ctx, cfg, acct, effectiveWallet, rs, positionCh, spotCh, feeCh, conn.send, &mgr.positions)
	}

	// Seed routes synchronously before the HL WS starts so that the first
	// webData2 (sent by HL immediately on subscription) is not dropped due to
	// an empty route set. runRoutesManager will re-seed in its goroutine and
	// watch for live changes after this.
	{
		sctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		if err := seedRoutes(sctx, cfg, accountRouteSets); err != nil {
			log.Printf("hyperliquid: initial route seed: %v", err)
		}
		cancel()
	}

	// Reconcile each account's believed-open orders against Hyperliquid's
	// actual live order state before anything else touches
	// quantbookMap/oidMap/cloidMap — all three start empty on every process
	// start even though orders may genuinely still be resting (or may have
	// already filled/cancelled) on the venue while this connector was down.
	// See reconcile.go/reconcileOpenOrders.
	for acctID, rs := range accountRouteSets {
		mgr, ok := accountManagers[acctID]
		if !ok {
			continue
		}
		for _, rc := range rs.snapshot() {
			rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			mgr.reconcileOpenOrders(rctx, rc)
			cancel()
		}
	}

	// Seed each account's per-symbol real-fee ledger from durable order
	// history before routes start changing live, so a restart doesn't
	// silently reset "fee paid on my still-open position" back to 0.
	// seededSymbols guards against re-seeding a symbol runRoutesManager sees
	// announced again later (e.g. a route update that doesn't change the
	// symbol) — ownership passes to runRoutesManager's goroutine after this
	// point, so no lock is needed on it.
	seededSymbols := make(map[string]map[string]bool) // account_id -> symbol -> seeded
	for acctID, rs := range accountRouteSets {
		feeCh, ok := accountFeeChs[acctID]
		if !ok {
			continue
		}
		wallet := accountWallets[acctID]
		seeded := make(map[string]bool)
		seededSymbols[acctID] = seeded
		for _, rc := range rs.snapshot() {
			if seeded[rc.Symbol] {
				continue
			}
			seeded[rc.Symbol] = true
			coin, ok := coinForSymbol(cfg, rc.Symbol)
			if !ok {
				log.Printf("hyperliquid: fee ledger seed for account=%s symbol=%s: unknown coin", acctID, rc.Symbol)
				continue
			}
			sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			val, err := seedFeeLedgerForSymbol(sctx, cfg, rc, wallet, coin)
			cancel()
			if err != nil {
				log.Printf("hyperliquid: fee ledger seed for account=%s symbol=%s: %v", acctID, rc.Symbol, err)
				continue
			}
			feeCh <- feeDelta{symbol: rc.Symbol, delta: val}
		}
	}

	// Routes manager — seeds from Quantbook HTTP API then watches the changes feed.
	go runRoutesManager(ctx, cfg, accountRouteSets, accountFeeChs, seededSymbols, accountWallets, conn)

	// Market publishers — one per symbol.
	for _, sym := range cfg.Symbols {
		sym := sym
		st := states[sym.Coin]
		go runMarket(ctx, cfg, sym, st.l2BookCh, conn.send, st.book)
	}

	// Hyperliquid WS — reconnects internally.
	go hlws.run(ctx)

	// Quantbook server connection — blocks until ctx is cancelled.
	conn.reconnectLoop(ctx, cfg)
	log.Println("hyperliquid: stopped")
}
