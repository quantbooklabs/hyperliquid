package main

import (
	"encoding/json"
	"testing"
)

func TestRouteOrder(t *testing.T) {
	makeEnv := func(accountID string) *Envelope {
		payload, _ := json.Marshal(OrderPayload{AccountID: accountID})
		return &Envelope{Type: TypeOrder, Topic: "order.hyperliquid.r1.BTC-USDC", Payload: payload}
	}

	recv := func(ch chan *Envelope) bool {
		select {
		case <-ch:
			return true
		default:
			return false
		}
	}

	t.Run("routes to matching account", func(t *testing.T) {
		c := newHLConn()
		ch1 := make(chan *Envelope, 1)
		ch2 := make(chan *Envelope, 1)
		c.addAccountRoute("account1", ch1)
		c.addAccountRoute("account2", ch2)

		c.routeOrder(makeEnv("account1"))
		if !recv(ch1) {
			t.Error("account1 channel should have received")
		}
		if recv(ch2) {
			t.Error("account2 channel should not have received")
		}
	})

	t.Run("unknown account_id drops envelope", func(t *testing.T) {
		c := newHLConn()
		ch := make(chan *Envelope, 1)
		c.addAccountRoute("account1", ch)

		c.routeOrder(makeEnv("unknown"))
		if recv(ch) {
			t.Error("channel should not receive envelope for unknown account")
		}
	})

	t.Run("no account_id in payload dispatches to default (empty key)", func(t *testing.T) {
		c := newHLConn()
		ch := make(chan *Envelope, 1)
		c.addAccountRoute("", ch) // registered without account_id (single-account config)

		c.routeOrder(makeEnv(""))
		if !recv(ch) {
			t.Error("should dispatch to the '' key when payload has no account_id")
		}
	})

	t.Run("missing account_id falls back to single named account", func(t *testing.T) {
		c := newHLConn()
		ch := make(chan *Envelope, 1)
		c.addAccountRoute("account1", ch)

		c.routeOrder(makeEnv(""))
		if !recv(ch) {
			t.Error("single-account: should receive even without account_id")
		}
	})

	t.Run("missing account_id with multiple accounts drops envelope", func(t *testing.T) {
		c := newHLConn()
		ch1 := make(chan *Envelope, 1)
		ch2 := make(chan *Envelope, 1)
		c.addAccountRoute("account1", ch1)
		c.addAccountRoute("account2", ch2)

		c.routeOrder(makeEnv(""))
		if recv(ch1) || recv(ch2) {
			t.Error("ambiguous: should not dispatch without account_id when multiple accounts registered")
		}
	})

	t.Run("second account routes independently", func(t *testing.T) {
		c := newHLConn()
		ch1 := make(chan *Envelope, 1)
		ch2 := make(chan *Envelope, 1)
		c.addAccountRoute("a1", ch1)
		c.addAccountRoute("a2", ch2)

		c.routeOrder(makeEnv("a2"))
		if recv(ch1) {
			t.Error("a1 should not receive")
		}
		if !recv(ch2) {
			t.Error("a2 should receive")
		}
	})
}
