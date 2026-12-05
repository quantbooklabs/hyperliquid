package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// nonce is a monotonically increasing counter ensuring each action has a unique nonce.
// Nonces must fall within (T - 2 days, T + 1 day) of the block timestamp.
var globalNonce atomic.Int64

func nextNonce() int64 {
	for {
		last := globalNonce.Load()
		candidate := time.Now().UnixMilli()
		if candidate <= last {
			candidate = last + 1
		}
		if globalNonce.CompareAndSwap(last, candidate) {
			return candidate
		}
	}
}

// fetchAssetIndex calls POST /info with type=meta and returns the 0-based asset
// index for the given coin name (e.g. "BTC" → 0).
func fetchAssetIndex(ctx context.Context, baseURL, coin string) (int, error) {
	body, err := hlPost(ctx, baseURL+"/info", map[string]any{"type": "meta"})
	if err != nil {
		return 0, fmt.Errorf("meta: %w", err)
	}

	var resp struct {
		Universe []struct {
			Name string `json:"name"`
		} `json:"universe"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return 0, fmt.Errorf("meta parse: %w", err)
	}

	for i, a := range resp.Universe {
		if a.Name == coin {
			return i, nil
		}
	}
	return 0, fmt.Errorf("coin %q not found in universe", coin)
}

// fetchSignedPositionSize calls POST /info with type=clearinghouseState and
// returns the current signed position size for coin (positive = long,
// negative = short, 0 = flat or no open position). Used to anchor
// seedFeeLedgerForSymbol's replay-based fee reconstruction against a known
// ground truth, rather than assuming the position was flat at the oldest
// order visible in the replay window.
func fetchSignedPositionSize(ctx context.Context, baseURL, wallet, coin string) (float64, error) {
	body, err := hlPost(ctx, baseURL+"/info", map[string]any{"type": "clearinghouseState", "user": wallet})
	if err != nil {
		return 0, fmt.Errorf("clearinghouseState: %w", err)
	}
	var resp WsWebData2
	if err := json.Unmarshal(body, &resp); err != nil {
		return 0, fmt.Errorf("clearinghouseState parse: %w", err)
	}
	for _, ap := range resp.AssetPositions {
		if ap.Position.Coin != coin {
			continue
		}
		szi, err := strconv.ParseFloat(ap.Position.Szi, 64)
		if err != nil {
			return 0, fmt.Errorf("clearinghouseState: parse szi %q: %w", ap.Position.Szi, err)
		}
		return szi, nil
	}
	return 0, nil // no entry for this coin — flat
}

// hlPost is a thin JSON POST helper with no retry logic.
func hlPost(ctx context.Context, url string, payload any) ([]byte, error) {
	b, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}
	return data, nil
}

// queryOrderStatus queries the /info endpoint for a single order by OID (int64)
// or cloid (string). Returns the HL status string: "open", "filled", "canceled",
// "rejected", "triggered", "marginCanceled", or "unknownOid".
// orderStatusResult is the outcome of an orderStatus query: the lifecycle
// status plus the venue's own numeric oid (needed to re-register tracking
// after a service restart, when the caller only has a cloid to query by).
type orderStatusResult struct {
	Status string
	Oid    int64
}

func queryOrderStatus(ctx context.Context, baseURL, wallet string, oid any) (orderStatusResult, error) {
	body := map[string]any{
		"type": "orderStatus",
		"user": wallet,
		"oid":  oid,
	}
	raw, err := hlPost(ctx, baseURL+"/info", body)
	if err != nil {
		return orderStatusResult{}, err
	}
	var resp struct {
		Status string `json:"status"` // "order" or "unknownOid"
		Order  *struct {
			Order struct {
				Oid int64 `json:"oid"`
			} `json:"order"`
			Status string `json:"status"`
		} `json:"order"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return orderStatusResult{}, fmt.Errorf("parse /info response: %w", err)
	}
	if resp.Status == "unknownOid" || resp.Order == nil {
		return orderStatusResult{Status: "unknownOid"}, nil
	}
	return orderStatusResult{Status: resp.Order.Status, Oid: resp.Order.Order.Oid}, nil
}

// fetchOpenOrders calls POST /info with type=openOrders and returns every
// order currently resting for wallet, across all coins (HL's openOrders has
// no per-coin/market filter, unlike queryOrderStatus). Each entry's field
// names line up exactly with WsBasicOrder's json tags (coin/side/limitPx/
// sz/oid/timestamp/origSz/cloid), including Cloid — unlike frontendOpenOrders
// (see data/hyperliquid-python-sdk's recorded cassette), which omits cloid
// entirely and so can't be used to correlate a venue order back to a Quantbook
// order_id.
func fetchOpenOrders(ctx context.Context, baseURL, wallet string) ([]WsBasicOrder, error) {
	body, err := hlPost(ctx, baseURL+"/info", map[string]any{"type": "openOrders", "user": wallet})
	if err != nil {
		return nil, fmt.Errorf("openOrders: %w", err)
	}
	var orders []WsBasicOrder
	if err := json.Unmarshal(body, &orders); err != nil {
		return nil, fmt.Errorf("openOrders parse: %w", err)
	}
	return orders, nil
}

// postExchange submits a signed action to /exchange. When vaultAddr is non-empty
// it is included in the payload so HL can reconstruct the action hash for
// signature verification (the hash includes the vault address bytes).
func postExchange(ctx context.Context, baseURL string, action any, sig SignatureResult, nonce int64, vaultAddr string) ([]byte, error) {
	payload := map[string]any{
		"action":    action,
		"nonce":     nonce,
		"signature": sig,
	}
	if vaultAddr != "" {
		payload["vaultAddress"] = vaultAddr
	}
	return hlPost(ctx, baseURL+"/exchange", payload)
}

// exchangeResponse is the shape of a successful /exchange reply.
// Response is RawMessage because HL returns a string on error and a struct on success.
type exchangeResponse struct {
	Status   string          `json:"status"`
	Response json.RawMessage `json:"response"`
}

type orderStatus struct {
	Resting *struct {
		Oid   int64   `json:"oid"`
		Cloid *string `json:"cloid"`
	} `json:"resting"`
	Filled *struct {
		TotalSz string `json:"totalSz"`
		AvgPx   string `json:"avgPx"`
		Oid     int64  `json:"oid"`
	} `json:"filled"`
	Error *string `json:"error"`
}

// OrderRequest is the input to placeOrder.
type OrderRequest struct {
	Coin       string
	IsBuy      bool
	Price      float64 // 0 = market (IOC with slippage)
	Size       float64
	Cloid      *string
	ReduceOnly bool
	PostOnly   bool // ignored for market orders (Price == 0)
}

// PlaceResult is the output of placeOrder.
type PlaceResult struct {
	Oid      int64
	Status   string  // "resting" or "filled"
	AvgPx    float64 // filled only
	FilledSz float64 // filled only
}

// placeOrder submits a single order to Hyperliquid.
// For market orders (Price == 0), it computes an IOC limit price from lastBook
// using the configured slippage. lastBook must be non-nil for market orders.
func placeOrder(ctx context.Context, cfg *Config, pk *ecdsa.PrivateKey, vaultAddr string, assetIdx int, req OrderRequest, lastBook *L2Book) (PlaceResult, error) {
	var limitPx string
	var tif Tif

	if req.Price == 0 {
		// Market order: IOC limit at best ask + slippage% (buy) or bid - slippage% (sell)
		if lastBook == nil || len(lastBook.Levels) < 2 {
			return PlaceResult{}, fmt.Errorf("market order requires a known L2 book")
		}
		slippage := cfg.SlippagePct / 100.0
		var px float64
		if req.IsBuy {
			if len(lastBook.Levels[1]) == 0 {
				return PlaceResult{}, fmt.Errorf("no asks in book")
			}
			px = lastBook.Levels[1][0].Px * (1 + slippage)
		} else {
			if len(lastBook.Levels[0]) == 0 {
				return PlaceResult{}, fmt.Errorf("no bids in book")
			}
			px = lastBook.Levels[0][0].Px * (1 - slippage)
		}
		limitPx = priceToWire(px)
		tif = TifIoc
	} else {
		limitPx = priceToWire(req.Price)
		tif = TifGtc
		if req.PostOnly {
			tif = TifAlo
		}
	}

	sizeStr := sizeToWire(req.Size)

	wire := OrderWire{
		Asset:      assetIdx,
		IsBuy:      req.IsBuy,
		LimitPx:    limitPx,
		Size:       sizeStr,
		ReduceOnly: req.ReduceOnly,
		OrderType:  OrderWireType{Limit: &OrderWireTypeLimit{Tif: tif}},
		Cloid:      req.Cloid,
	}

	action := OrderAction{
		Type:     "order",
		Orders:   []OrderWire{wire},
		Grouping: "na",
	}

	nonce := nextNonce()
	sig, err := signL1Action(pk, action, vaultAddr, nonce, nil, false)
	if err != nil {
		return PlaceResult{}, fmt.Errorf("sign: %w", err)
	}

	raw, err := postExchange(ctx, cfg.HLRestURL, action, sig, nonce, vaultAddr)
	if err != nil {
		return PlaceResult{}, fmt.Errorf("post: %w", err)
	}

	var exResp exchangeResponse
	if err := json.Unmarshal(raw, &exResp); err != nil {
		return PlaceResult{}, fmt.Errorf("parse response: %w", err)
	}
	if exResp.Status != "ok" {
		return PlaceResult{}, fmt.Errorf("exchange error: %s", string(raw))
	}

	var respBody struct {
		Type string `json:"type"`
		Data struct {
			Statuses []orderStatus `json:"statuses"`
		} `json:"data"`
	}
	if err := json.Unmarshal(exResp.Response, &respBody); err != nil {
		return PlaceResult{}, fmt.Errorf("parse response body: %w", err)
	}
	if len(respBody.Data.Statuses) == 0 {
		return PlaceResult{}, fmt.Errorf("no statuses in response")
	}

	st := respBody.Data.Statuses[0]
	if st.Error != nil {
		return PlaceResult{}, fmt.Errorf("order rejected: %s", *st.Error)
	}
	if st.Resting != nil {
		return PlaceResult{Oid: st.Resting.Oid, Status: "resting"}, nil
	}
	if st.Filled != nil {
		avgPx, _ := strconv.ParseFloat(st.Filled.AvgPx, 64)
		filledSz, _ := strconv.ParseFloat(st.Filled.TotalSz, 64)
		return PlaceResult{
			Oid:      st.Filled.Oid,
			Status:   "filled",
			AvgPx:    avgPx,
			FilledSz: filledSz,
		}, nil
	}

	return PlaceResult{}, fmt.Errorf("unexpected empty status in response")
}

// modifyOrder amends a resting order to a new price and/or size using batchModify.
// HL cancels the old order and creates a new one — returns the new OID assigned by the exchange.
// Because batchModify submits a brand-new OrderWire rather than a true in-place amend,
// reduceOnly/postOnly must be re-specified here from the order's original values or they
// would silently reset to false/GTC on every reprice/resize.
func modifyOrder(ctx context.Context, cfg *Config, pk *ecdsa.PrivateKey, vaultAddr string, assetIdx int, oid int64, isBuy bool, newPrice, newSz float64, reduceOnly, postOnly bool) (int64, error) {
	tif := TifGtc
	if postOnly {
		tif = TifAlo
	}
	wire := OrderWire{
		Asset:      assetIdx,
		IsBuy:      isBuy,
		LimitPx:    priceToWire(newPrice),
		Size:       sizeToWire(newSz),
		ReduceOnly: reduceOnly,
		OrderType:  OrderWireType{Limit: &OrderWireTypeLimit{Tif: tif}},
	}

	action := BatchModifyAction{
		Type:     "batchModify",
		Modifies: []ModifyWire{{Oid: oid, Order: wire}},
	}

	nonce := nextNonce()
	sig, err := signL1Action(pk, action, vaultAddr, nonce, nil, false)
	if err != nil {
		return 0, fmt.Errorf("sign: %w", err)
	}

	raw, err := postExchange(ctx, cfg.HLRestURL, action, sig, nonce, vaultAddr)
	if err != nil {
		return 0, fmt.Errorf("post: %w", err)
	}

	var exResp exchangeResponse
	if err := json.Unmarshal(raw, &exResp); err != nil {
		return 0, fmt.Errorf("parse response: %w", err)
	}
	if exResp.Status != "ok" {
		return 0, fmt.Errorf("modify failed: %s", string(raw))
	}

	var respBody struct {
		Type string `json:"type"`
		Data struct {
			Statuses []orderStatus `json:"statuses"`
		} `json:"data"`
	}
	if err := json.Unmarshal(exResp.Response, &respBody); err != nil {
		return 0, fmt.Errorf("parse batchModify response: %w", err)
	}
	if len(respBody.Data.Statuses) == 0 {
		return 0, fmt.Errorf("no statuses in batchModify response")
	}
	st := respBody.Data.Statuses[0]
	if st.Error != nil {
		return 0, fmt.Errorf("modify rejected: %s", *st.Error)
	}
	if st.Resting == nil {
		return 0, fmt.Errorf("unexpected empty resting in batchModify response")
	}
	return st.Resting.Oid, nil
}

// cancelOrder cancels an order by OID.
func cancelOrder(ctx context.Context, cfg *Config, pk *ecdsa.PrivateKey, vaultAddr string, assetIdx int, oid int64) error {
	action := CancelAction{
		Type:    "cancel",
		Cancels: []CancelOrderWire{{Asset: assetIdx, OrderID: oid}},
	}

	nonce := nextNonce()
	sig, err := signL1Action(pk, action, vaultAddr, nonce, nil, false)
	if err != nil {
		return fmt.Errorf("sign: %w", err)
	}

	raw, err := postExchange(ctx, cfg.HLRestURL, action, sig, nonce, vaultAddr)
	if err != nil {
		return fmt.Errorf("post: %w", err)
	}

	var exResp struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(raw, &exResp); err != nil {
		return fmt.Errorf("parse response: %w", err)
	}
	if exResp.Status != "ok" {
		return fmt.Errorf("cancel failed: %s", string(raw))
	}
	return nil
}

// priceToWire rounds a price to 5 significant figures then formats it as a
// trimmed decimal string, matching Hyperliquid's price precision requirements.
func priceToWire(px float64) string {
	return floatToWire(roundSigFigs(px, 5))
}

// sizeToWire formats a size as a trimmed decimal string.
func sizeToWire(sz float64) string {
	return floatToWire(sz)
}

// floatToWire formats a float64 to 8 decimal places then strips trailing zeros.
func floatToWire(x float64) string {
	s := fmt.Sprintf("%.8f", x)
	if s == "-0.00000000" {
		s = "0.00000000"
	}
	s = strings.TrimRight(s, "0")
	s = strings.TrimRight(s, ".")
	return s
}

// roundSigFigs rounds x to n significant figures.
func roundSigFigs(x float64, n int) float64 {
	if x == 0 {
		return 0
	}
	abs := math.Abs(x)
	mag := math.Floor(math.Log10(abs))
	factor := math.Pow(10, float64(n-1)-mag)
	return math.Copysign(math.Round(abs*factor)/factor, x)
}
