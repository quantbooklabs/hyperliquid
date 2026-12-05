package main

import "testing"

// TestDispatchSpotState uses a response shape matching HL's documented
// spotState push (https://hyperliquid.gitbook.io — WebSocket subscriptions),
// confirmed against the same balance field shape already captured live for
// the REST spotClearinghouseState endpoint (coin/token/hold/total/entryNtl).
func TestDispatchSpotState(t *testing.T) {
	const sample = `{"user":"0xUSER","spotState":{"balances":[{"coin":"USDC","token":0,"hold":"0.0","total":"1103.445301","entryNtl":"0.0"}]}}`

	ch := make(chan WsSpotState, 1)
	w := &hlWS{spotSubs: []spotSub{{wallet: "0xUSER", ch: ch}}}
	w.dispatch("spotState", []byte(sample), "0xUSER")

	select {
	case ws := <-ch:
		got := spotUSDCFromState(ws)
		if got != 1103.445301 {
			t.Errorf("spotUSDCFromState = %v, want 1103.445301", got)
		}
	default:
		t.Fatal("expected a WsSpotState on ch")
	}
}

func TestDispatchSpotState_WalletMismatchIgnored(t *testing.T) {
	const sample = `{"user":"0xOTHER","spotState":{"balances":[{"coin":"USDC","total":"5.0"}]}}`

	ch := make(chan WsSpotState, 1)
	w := &hlWS{spotSubs: []spotSub{{wallet: "0xUSER", ch: ch}}}
	w.dispatch("spotState", []byte(sample), "0xOTHER")

	select {
	case ws := <-ch:
		t.Fatalf("expected no push for mismatched wallet, got %+v", ws)
	default:
	}
}

func TestDispatchSpotState_NoSubsIsNoop(t *testing.T) {
	w := &hlWS{}
	// Must not panic with zero registered subs.
	w.dispatch("spotState", []byte(`{"user":"0xUSER","spotState":{"balances":[]}}`), "0xUSER")
}
