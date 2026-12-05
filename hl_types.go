package main

// Tif is the time-in-force for limit orders.
type Tif string

const (
	TifGtc Tif = "Gtc"
	TifIoc Tif = "Ioc"
	TifAlo Tif = "Alo"
)

// Tpsl is the advanced trigger order type.
type Tpsl string

const (
	TpslTakeProfit Tpsl = "tp"
	TpslStopLoss   Tpsl = "sl"
)

// BuilderInfo carries optional builder fee info on orders.
type BuilderInfo struct {
	Builder string `json:"b" msgpack:"b"`
	Fee     int    `json:"f" msgpack:"f"`
}

// OrderWireTypeLimit is a limit order specifying time-in-force.
type OrderWireTypeLimit struct {
	Tif Tif `json:"tif" msgpack:"tif"`
}

// OrderWireTypeTrigger is a stop-loss / take-profit trigger order.
// CRITICAL: field order must match Python SDK: isMarket, triggerPx, tpsl.
type OrderWireTypeTrigger struct {
	IsMarket  bool   `json:"isMarket"  msgpack:"isMarket"`
	TriggerPx string `json:"triggerPx" msgpack:"triggerPx"`
	Tpsl      Tpsl   `json:"tpsl"      msgpack:"tpsl"`
}

// OrderWireType holds either a limit or trigger sub-type.
type OrderWireType struct {
	Limit   *OrderWireTypeLimit   `json:"limit,omitempty"   msgpack:"limit,omitempty"`
	Trigger *OrderWireTypeTrigger `json:"trigger,omitempty" msgpack:"trigger,omitempty"`
}

// OrderWire is the wire format for a single order.
// CRITICAL: field order must exactly match Python SDK insertion order: a b p s r t c.
type OrderWire struct {
	Asset      int           `json:"a"           msgpack:"a"`
	IsBuy      bool          `json:"b"           msgpack:"b"`
	LimitPx    string        `json:"p"           msgpack:"p"`
	Size       string        `json:"s"           msgpack:"s"`
	ReduceOnly bool          `json:"r"           msgpack:"r"`
	OrderType  OrderWireType `json:"t"           msgpack:"t"`
	Cloid      *string       `json:"c,omitempty" msgpack:"c,omitempty"`
}

// OrderAction is the top-level action sent to /exchange for placing orders.
// CRITICAL: field order must match Python SDK insertion order for msgpack hash.
type OrderAction struct {
	Type     string       `json:"type"              msgpack:"type"`
	Dex      string       `json:"dex,omitempty"     msgpack:"dex,omitempty"`
	Orders   []OrderWire  `json:"orders"            msgpack:"orders"`
	Grouping string       `json:"grouping"          msgpack:"grouping"`
	Builder  *BuilderInfo `json:"builder,omitempty" msgpack:"builder,omitempty"`
}

// CancelOrderWire is the wire format for a single cancel-by-oid entry.
type CancelOrderWire struct {
	Asset   int   `json:"a" msgpack:"a"`
	OrderID int64 `json:"o" msgpack:"o"`
}

// CancelAction is the top-level action sent to /exchange for cancelling orders.
type CancelAction struct {
	Type    string            `json:"type"          msgpack:"type"`
	Dex     string            `json:"dex,omitempty" msgpack:"dex,omitempty"`
	Cancels []CancelOrderWire `json:"cancels"       msgpack:"cancels"`
}

// ModifyWire is one entry in a batchModify action.
// CRITICAL: field order must match HL Python SDK for msgpack hash: oid, order.
type ModifyWire struct {
	Oid   int64     `json:"oid"   msgpack:"oid"`
	Order OrderWire `json:"order" msgpack:"order"`
}

// BatchModifyAction is the top-level action for amending resting orders.
// CRITICAL: field order must match HL Python SDK for msgpack hash: type, modifies.
type BatchModifyAction struct {
	Type     string       `json:"type"          msgpack:"type"`
	Dex      string       `json:"dex,omitempty" msgpack:"dex,omitempty"`
	Modifies []ModifyWire `json:"modifies"      msgpack:"modifies"`
}

// SignatureResult is the r/s/v ECDSA signature returned in /exchange payloads.
type SignatureResult struct {
	R string `json:"r"`
	S string `json:"s"`
	V int    `json:"v"`
}

// OrderStatusValue is the lifecycle state reported by Hyperliquid.
type OrderStatusValue string

const (
	OrderStatusOpen             OrderStatusValue = "open"
	OrderStatusFilled           OrderStatusValue = "filled"
	OrderStatusCanceled         OrderStatusValue = "canceled"
	OrderStatusTriggered        OrderStatusValue = "triggered"
	OrderStatusRejected         OrderStatusValue = "rejected"
	OrderStatusMarginCanceled   OrderStatusValue = "marginCanceled"
)

// WsBasicOrder is the core order fields in a WS orderUpdates message.
type WsBasicOrder struct {
	Coin      string  `json:"coin"`
	Side      string  `json:"side"`
	LimitPx   string  `json:"limitPx"`
	Sz        string  `json:"sz"`
	Oid       int64   `json:"oid"`
	Timestamp int64   `json:"timestamp"`
	OrigSz    string  `json:"origSz"`
	Cloid     *string `json:"cloid"`
}

// WsOrder is one entry in an orderUpdates WS push.
type WsOrder struct {
	Order           WsBasicOrder     `json:"order"`
	Status          OrderStatusValue `json:"status"`
	StatusTimestamp int64            `json:"statusTimestamp"`
}

// WsFill is one trade execution in a userFills WS push. Oid correlates the
// fill back to the order it belongs to.
type WsFill struct {
	Coin     string `json:"coin"`
	Px       string `json:"px"`
	Sz       string `json:"sz"`
	Side     string `json:"side"`
	Time     int64  `json:"time"`
	Oid      int64  `json:"oid"`
	Tid      int64  `json:"tid"`
	Fee      string `json:"fee"`      // quote-currency fee for this fill; negative means rebate
	FeeToken string `json:"feeToken"` // asset the fee is denominated in
}

// WsUserFills is the payload of a userFills WS push. The first push after
// subscribing has IsSnapshot=true and carries the account's fill backlog;
// subsequent pushes are live, IsSnapshot=false.
type WsUserFills struct {
	IsSnapshot bool     `json:"isSnapshot"`
	User       string   `json:"user"`
	Fills      []WsFill `json:"fills"`
}

// L2Level is one price level in the order book.
type L2Level struct {
	N  int     `json:"n"`
	Px float64 `json:"px,string"`
	Sz float64 `json:"sz,string"`
}

// L2Book is a full order book snapshot from the l2Book WS channel.
// Levels[0] is bids (descending), Levels[1] is asks (ascending).
type L2Book struct {
	Coin   string      `json:"coin"`
	Levels [][]L2Level `json:"levels"`
	Time   int64       `json:"time"`
}

// WsCumFunding holds cumulative funding totals inside a position.
type WsCumFunding struct {
	AllTime     string `json:"allTime"`
	SinceChange string `json:"sinceChange"`
	SinceOpen   string `json:"sinceOpen"`
}

// WsPositionData is the inner position object in a webData2 assetPositions entry.
// Szi is a signed size string: positive = long, negative = short, "0" = flat.
type WsPositionData struct {
	Coin          string       `json:"coin"`
	Szi           string       `json:"szi"`
	EntryPx       string       `json:"entryPx"`
	PositionValue string       `json:"positionValue"`
	UnrealizedPnl string       `json:"unrealizedPnl"`
	LiquidationPx *string      `json:"liquidationPx"` // null when no open position
	MarginUsed    string       `json:"marginUsed"`
	CumFunding    WsCumFunding `json:"cumFunding"`
}

// WsAssetPosition wraps a position with its hedging type.
type WsAssetPosition struct {
	Position WsPositionData `json:"position"`
	Type     string         `json:"type"`
}

// WsMarginSummary holds account-level equity/margin totals inside a webData2 push.
type WsMarginSummary struct {
	AccountValue    string `json:"accountValue"`
	TotalNtlPos     string `json:"totalNtlPos"`
	TotalMarginUsed string `json:"totalMarginUsed"`
}

// WsWebData2 is the payload of a webData2 WS push.
type WsWebData2 struct {
	AssetPositions []WsAssetPosition `json:"assetPositions"`
	MarginSummary  WsMarginSummary   `json:"marginSummary"`
	Withdrawable   string            `json:"withdrawable"`
}

// WsSpotBalance is one entry in a spotState WS push's balances array.
type WsSpotBalance struct {
	Coin  string `json:"coin"`
	Total string `json:"total"`
}

// WsSpotState is the payload of a spotState WS push (spot wallet balances,
// separate from clearinghouseState's perps-only margin data).
type WsSpotState struct {
	Balances []WsSpotBalance `json:"balances"`
}
