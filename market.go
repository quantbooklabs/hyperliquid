package main

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/rs/xid"
)

// bookStore holds the most-recent L2Book for one symbol.
// runMarket is the sole writer; the order manager reads it for IOC pricing.
type bookStore struct {
	ptr atomic.Pointer[L2Book]
}

func (b *bookStore) load() *L2Book     { return b.ptr.Load() }
func (b *bookStore) store(book L2Book) { b.ptr.Store(&book) }

// runMarket drains l2BookCh and publishes snapshot + ticker envelopes to send
// for every book update. It also keeps store current so the order manager can
// price market (IOC) orders against the latest best bid/ask.
func runMarket(
	ctx context.Context,
	cfg *Config,
	sym SymbolConfig,
	l2BookCh <-chan L2Book,
	send chan<- *Envelope,
	store *bookStore,
) {
	for {
		select {
		case <-ctx.Done():
			return
		case book, ok := <-l2BookCh:
			if !ok {
				return
			}
			store.store(book)
			sendEnv(ctx, send, buildSnapshot(cfg, sym, book))
			sendEnv(ctx, send, buildTicker(cfg, sym, book))
		}
	}
}

func buildSnapshot(cfg *Config, sym SymbolConfig, book L2Book) *Envelope {
	levels := make([]BookLevel, 0, len(book.Levels[0])+len(book.Levels[1]))
	if len(book.Levels) >= 2 {
		for _, lvl := range book.Levels[0] {
			levels = append(levels, BookLevel{Price: lvl.Px, Size: lvl.Sz, Side: "bid"})
		}
		for _, lvl := range book.Levels[1] {
			levels = append(levels, BookLevel{Price: lvl.Px, Size: lvl.Sz, Side: "ask"})
		}
	}
	payload, _ := json.Marshal(SnapshotPayload{Symbol: sym.Symbol, Book: levels})
	return newEnvelope(cfg, TypeSnapshot,
		fmt.Sprintf("market.%s.%s", cfg.Venue, sym.Symbol),
		payload)
}

func buildTicker(cfg *Config, sym SymbolConfig, book L2Book) *Envelope {
	var bestBid, bestAsk, mid float64
	if len(book.Levels) >= 2 && len(book.Levels[0]) > 0 && len(book.Levels[1]) > 0 {
		bestBid = book.Levels[0][0].Px
		bestAsk = book.Levels[1][0].Px
		mid = (bestBid + bestAsk) / 2
	}
	payload, _ := json.Marshal(TickerPayload{
		Symbol:  sym.Symbol,
		Price:   mid,
		BestBid: bestBid,
		BestAsk: bestAsk,
	})
	return newEnvelope(cfg, TypeTicker,
		fmt.Sprintf("market.%s.%s", cfg.Venue, sym.Symbol),
		payload)
}

func newEnvelope(cfg *Config, msgType, topic string, payload json.RawMessage) *Envelope {
	return &Envelope{
		ID:      xid.New().String(),
		Type:    msgType,
		Version: "1.1",
		TS:      time.Now().UnixNano(),
		Source:  cfg.Name,
		Topic:   topic,
		Payload: payload,
	}
}

func sendEnv(ctx context.Context, ch chan<- *Envelope, env *Envelope) {
	select {
	case ch <- env:
	case <-ctx.Done():
	default: // drop if send buffer is full — market data is ephemeral
	}
}
