package main

import (
	"encoding/json"
	"strconv"
	"sync"
	"time"
)

// fundingInfo is the latest funding context for one symbol, pushed by HL's
// activeAssetCtx channel. rate is the hourly rate for the upcoming
// settlement; oracle is the price basis Hyperliquid uses for funding payments.
type fundingInfo struct {
	rate   float64
	oracle float64
}

// fundingStore maps symbol → fundingInfo. Asset contexts are account
// independent, so one process-wide store is shared by every account's
// position publisher.
var fundingStore sync.Map

// wsActiveAssetCtx is the data body of an activeAssetCtx push.
type wsActiveAssetCtx struct {
	Coin string `json:"coin"`
	Ctx  struct {
		Funding  json.Number `json:"funding"`
		OraclePx json.Number `json:"oraclePx"`
	} `json:"ctx"`
}

// parseNum accepts both JSON numbers and quoted numbers.
func parseNum(n json.Number) float64 {
	f, _ := strconv.ParseFloat(string(n), 64)
	return f
}

// storeAssetCtx parses an activeAssetCtx push and records it under symbol.
func storeAssetCtx(symbol string, ctx wsActiveAssetCtx) {
	fundingStore.Store(symbol, fundingInfo{
		rate:   parseNum(ctx.Ctx.Funding),
		oracle: parseNum(ctx.Ctx.OraclePx),
	})
}

// nextHourlyFunding returns the unix-ms time of the next top of the hour,
// when Hyperliquid settles funding.
func nextHourlyFunding(now time.Time) int64 {
	return now.Truncate(time.Hour).Add(time.Hour).UnixMilli()
}

// fundingAmount is the estimated signed amount a position receives (+) or
// pays (-) at the next settlement. Longs pay when rate > 0.
func fundingAmount(side string, size, price, rate float64) float64 {
	signed := size
	switch side {
	case "short":
		signed = -size
	case "flat":
		return 0
	}
	return -signed * price * rate
}

// applyFunding fills payload's next-funding fields from the latest asset
// context for its symbol, if one has been received. Flat positions are left
// untouched.
func applyFunding(payload *PositionPayload, now time.Time) {
	if payload == nil || payload.Side == "flat" || payload.Size == 0 {
		return
	}
	v, ok := fundingStore.Load(payload.Symbol)
	if !ok {
		return
	}
	fi := v.(fundingInfo)
	price := fi.oracle
	if price == 0 {
		price = payload.MarkPrice
	}
	payload.FundingRate = fi.rate
	payload.NextFundingTime = nextHourlyFunding(now)
	payload.NextFundingAmount = fundingAmount(payload.Side, payload.Size, price, fi.rate)
}
