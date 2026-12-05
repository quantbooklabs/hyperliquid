package main

import (
	"bytes"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/vmihailenco/msgpack/v5"
)

// TestOrderWireMsgpackFieldOrder verifies that OrderWire serialises in exactly the
// same field order as the Python SDK (a, b, p, s, r, t, c), producing a byte-for-byte
// identical msgpack payload.
//
// Reference hex was verified against the Python SDK:
//
//	{"a": 0, "b": True, "p": "40000", "s": "0.001", "r": False,
//	 "t": {"limit": {"tif": "Gtc"}}}
func TestOrderWireMsgpackFieldOrder(t *testing.T) {
	order := OrderWire{
		Asset:      0,
		IsBuy:      true,
		LimitPx:    "40000",
		Size:       "0.001",
		ReduceOnly: false,
		OrderType: OrderWireType{
			Limit: &OrderWireTypeLimit{Tif: TifGtc},
		},
	}

	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	enc.UseCompactInts(true)
	if err := enc.Encode(order); err != nil {
		t.Fatalf("encode: %v", err)
	}

	got := hex.EncodeToString(buf.Bytes())
	want := "86a16100a162c3a170a53430303030a173a5302e303031a172c2a17481a56c696d697481a3746966a3477463"

	if got != want {
		t.Errorf("msgpack field order mismatch\ngot:  %s\nwant: %s", got, want)
	}
}

// TestConvertStr16ToStr8_NoMutation checks that payloads without 0xda pass through unchanged.
func TestConvertStr16ToStr8_NoMutation(t *testing.T) {
	action := map[string]int{"x": 1, "y": 2}
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	enc.UseCompactInts(true)
	enc.SetSortMapKeys(true)
	if err := enc.Encode(action); err != nil {
		t.Fatalf("encode: %v", err)
	}
	original := buf.Bytes()
	if bytes.Contains(original, []byte{0xda}) {
		t.Fatal("test precondition: payload must not contain 0xda")
	}
	if got := convertStr16ToStr8(original); !bytes.Equal(got, original) {
		t.Errorf("payload mutated: got %x", got)
	}
}

// TestConvertStr16ToStr8_LegitimateStr16 checks that a real str16 string (< 256 bytes)
// is correctly rewritten to str8.
func TestConvertStr16ToStr8_LegitimateStr16(t *testing.T) {
	payload := strings.Repeat("A", 100)
	str16 := []byte{0xda, 0x00, byte(len(payload))}
	str16 = append(str16, []byte(payload)...)

	want := []byte{0xd9, byte(len(payload))}
	want = append(want, []byte(payload)...)

	if got := convertStr16ToStr8(str16); !bytes.Equal(got, want) {
		t.Errorf("str16 not converted: got %x, want %x", got, want)
	}
}

// TestConvertStr16ToStr8_Uint64ContainingDA verifies that a uint64 whose big-endian
// encoding embeds 0xda is never corrupted by the structure-aware walker.
func TestConvertStr16ToStr8_Uint64ContainingDA(t *testing.T) {
	action := CancelAction{
		Type:    "cancel",
		Cancels: []CancelOrderWire{{Asset: 0, OrderID: 361731063972}},
	}
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	enc.UseCompactInts(true)
	if err := enc.Encode(action); err != nil {
		t.Fatalf("encode: %v", err)
	}
	original := buf.Bytes()
	converted := convertStr16ToStr8(original)
	if !bytes.Equal(original, converted) {
		t.Errorf("uint64 containing 0xda was corrupted\noriginal:  %s\nconverted: %s",
			hex.EncodeToString(original), hex.EncodeToString(converted))
	}
}

// TestConvertStr16ToStr8_NestedContainers checks that str16 values nested inside
// arrays and maps are also rewritten.
func TestConvertStr16ToStr8_NestedContainers(t *testing.T) {
	payload := strings.Repeat("B", 200)
	// fixarray(1) -> fixmap(1) -> fixstr "k" -> str16(200 bytes)
	input := []byte{0x91, 0x81, 0xa1, 0x6b, 0xda, 0x00, 0xc8}
	input = append(input, []byte(payload)...)

	want := []byte{0x91, 0x81, 0xa1, 0x6b, 0xd9, 0xc8}
	want = append(want, []byte(payload)...)

	if got := convertStr16ToStr8(input); !bytes.Equal(got, want) {
		t.Errorf("nested str16 not converted: got %x, want %x", got, want)
	}
}

// TestConvertStr16ToStr8_Idempotent checks that applying the conversion twice
// produces the same result as applying it once.
func TestConvertStr16ToStr8_Idempotent(t *testing.T) {
	action := CancelAction{
		Type:    "cancel",
		Cancels: []CancelOrderWire{{Asset: 0, OrderID: 361731063972}},
	}
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	enc.UseCompactInts(true)
	if err := enc.Encode(action); err != nil {
		t.Fatalf("encode: %v", err)
	}
	once := convertStr16ToStr8(buf.Bytes())
	twice := convertStr16ToStr8(once)
	if !bytes.Equal(once, twice) {
		t.Error("convertStr16ToStr8 is not idempotent")
	}
}

// TestActionHashDeterministic checks that actionHash returns the same 32-byte hash
// on repeated calls with the same inputs.
func TestActionHashDeterministic(t *testing.T) {
	action := CancelAction{
		Type:    "cancel",
		Cancels: []CancelOrderWire{{Asset: 0, OrderID: 361731063972}},
	}
	nonce := int64(1703001234567)
	h1 := actionHash(action, "", nonce, nil)
	h2 := actionHash(action, "", nonce, nil)
	if !bytes.Equal(h1, h2) {
		t.Error("actionHash is not deterministic")
	}
	if len(h1) != 32 {
		t.Errorf("expected 32-byte hash, got %d", len(h1))
	}
	if bytes.Equal(h1, make([]byte, 32)) {
		t.Error("hash must not be all zeros")
	}
}
