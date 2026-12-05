package main

import (
	"bytes"
	"crypto/ecdsa"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/common/math"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/signer/core/apitypes"
	"github.com/vmihailenco/msgpack/v5"
)

func timestampMs() int64 {
	return time.Now().UnixMilli()
}

func addressToBytes(address string) []byte {
	address = strings.TrimPrefix(address, "0x")
	b, _ := hex.DecodeString(address)
	return b
}

// convertStr16ToStr8 rewrites msgpack str16 (0xda + 2-byte len) to str8 (0xd9 + 1-byte len)
// for strings < 256 bytes, matching Python's msgpack encoder output.
// It walks the structure-aware msgpack tree so it never misidentifies data bytes as format bytes.
func convertStr16ToStr8(data []byte) []byte {
	result := make([]byte, 0, len(data))
	pos := 0
	for pos < len(data) {
		consumed := walkMsgpackValue(data, pos, &result)
		if consumed <= 0 {
			result = append(result, data[pos:]...)
			break
		}
		pos += consumed
	}
	return result
}

// walkMsgpackValue processes one msgpack value at data[pos], appending its
// (potentially converted) bytes to *result. Returns bytes consumed, or 0 on error.
func walkMsgpackValue(data []byte, pos int, result *[]byte) int {
	if pos >= len(data) {
		return 0
	}
	b := data[pos]
	remaining := len(data) - pos

	// positive fixint (0x00–0x7f), negative fixint (0xe0–0xff), nil/bool (0xc0–0xc3)
	if b <= 0x7f || b >= 0xe0 || (b >= 0xc0 && b <= 0xc3) {
		*result = append(*result, b)
		return 1
	}

	// fixstr (0xa0–0xbf)
	if b >= 0xa0 && b <= 0xbf {
		n := int(b & 0x1f)
		total := 1 + n
		if remaining < total {
			return 0
		}
		*result = append(*result, data[pos:pos+total]...)
		return total
	}

	// fixmap (0x80–0x8f)
	if b >= 0x80 && b <= 0x8f {
		count := int(b & 0x0f)
		*result = append(*result, b)
		consumed := 1
		for i := 0; i < count*2; i++ {
			c := walkMsgpackValue(data, pos+consumed, result)
			if c <= 0 {
				return 0
			}
			consumed += c
		}
		return consumed
	}

	// fixarray (0x90–0x9f)
	if b >= 0x90 && b <= 0x9f {
		count := int(b & 0x0f)
		*result = append(*result, b)
		consumed := 1
		for i := 0; i < count; i++ {
			c := walkMsgpackValue(data, pos+consumed, result)
			if c <= 0 {
				return 0
			}
			consumed += c
		}
		return consumed
	}

	switch b {
	case 0xca: // float32
		return copyFixed(data, pos, 5, result)
	case 0xcb: // float64
		return copyFixed(data, pos, 9, result)
	case 0xcc: // uint8
		return copyFixed(data, pos, 2, result)
	case 0xcd: // uint16
		return copyFixed(data, pos, 3, result)
	case 0xce: // uint32
		return copyFixed(data, pos, 5, result)
	case 0xcf: // uint64
		return copyFixed(data, pos, 9, result)
	case 0xd0: // int8
		return copyFixed(data, pos, 2, result)
	case 0xd1: // int16
		return copyFixed(data, pos, 3, result)
	case 0xd2: // int32
		return copyFixed(data, pos, 5, result)
	case 0xd3: // int64
		return copyFixed(data, pos, 9, result)
	case 0xd4: // fixext1
		return copyFixed(data, pos, 3, result)
	case 0xd5: // fixext2
		return copyFixed(data, pos, 4, result)
	case 0xd6: // fixext4
		return copyFixed(data, pos, 6, result)
	case 0xd7: // fixext8
		return copyFixed(data, pos, 10, result)
	case 0xd8: // fixext16
		return copyFixed(data, pos, 18, result)
	case 0xc4: // bin8
		return copyVarLen(data, pos, 1, result)
	case 0xc5: // bin16
		return copyVarLen(data, pos, 2, result)
	case 0xc6: // bin32
		return copyVarLen(data, pos, 4, result)
	case 0xc7: // ext8
		return copyExtVarLen(data, pos, 1, result)
	case 0xc8: // ext16
		return copyExtVarLen(data, pos, 2, result)
	case 0xc9: // ext32
		return copyExtVarLen(data, pos, 4, result)
	case 0xd9: // str8 — already compact
		return copyVarLen(data, pos, 1, result)
	case 0xda: // str16 — convert to str8 if length < 256
		if remaining < 3 {
			return 0
		}
		length := (int(data[pos+1]) << 8) | int(data[pos+2])
		total := 3 + length
		if remaining < total {
			return 0
		}
		if length < 256 {
			*result = append(*result, 0xd9, byte(length)) // #nosec G115
			*result = append(*result, data[pos+3:pos+total]...)
		} else {
			*result = append(*result, data[pos:pos+total]...)
		}
		return total
	case 0xdb: // str32
		return copyVarLen(data, pos, 4, result)
	case 0xdc: // array16
		if remaining < 3 {
			return 0
		}
		count := (int(data[pos+1]) << 8) | int(data[pos+2])
		*result = append(*result, data[pos:pos+3]...)
		consumed := 3
		for i := 0; i < count; i++ {
			c := walkMsgpackValue(data, pos+consumed, result)
			if c <= 0 {
				return 0
			}
			consumed += c
		}
		return consumed
	case 0xdd: // array32
		if remaining < 5 {
			return 0
		}
		count := (int(data[pos+1]) << 24) | (int(data[pos+2]) << 16) | (int(data[pos+3]) << 8) | int(data[pos+4])
		*result = append(*result, data[pos:pos+5]...)
		consumed := 5
		for i := 0; i < count; i++ {
			c := walkMsgpackValue(data, pos+consumed, result)
			if c <= 0 {
				return 0
			}
			consumed += c
		}
		return consumed
	case 0xde: // map16
		if remaining < 3 {
			return 0
		}
		count := (int(data[pos+1]) << 8) | int(data[pos+2])
		*result = append(*result, data[pos:pos+3]...)
		consumed := 3
		for i := 0; i < count*2; i++ {
			c := walkMsgpackValue(data, pos+consumed, result)
			if c <= 0 {
				return 0
			}
			consumed += c
		}
		return consumed
	case 0xdf: // map32
		if remaining < 5 {
			return 0
		}
		count := (int(data[pos+1]) << 24) | (int(data[pos+2]) << 16) | (int(data[pos+3]) << 8) | int(data[pos+4])
		*result = append(*result, data[pos:pos+5]...)
		consumed := 5
		for i := 0; i < count*2; i++ {
			c := walkMsgpackValue(data, pos+consumed, result)
			if c <= 0 {
				return 0
			}
			consumed += c
		}
		return consumed
	default:
		*result = append(*result, b)
		return 1
	}
}

func copyFixed(data []byte, pos, size int, result *[]byte) int {
	if len(data)-pos < size {
		return 0
	}
	*result = append(*result, data[pos:pos+size]...)
	return size
}

func copyVarLen(data []byte, pos, lenBytes int, result *[]byte) int {
	headerSize := 1 + lenBytes
	if len(data)-pos < headerSize {
		return 0
	}
	length := readLen(data, pos+1, lenBytes)
	total := headerSize + length
	if len(data)-pos < total {
		return 0
	}
	*result = append(*result, data[pos:pos+total]...)
	return total
}

func copyExtVarLen(data []byte, pos, lenBytes int, result *[]byte) int {
	headerSize := 1 + lenBytes + 1
	if len(data)-pos < headerSize {
		return 0
	}
	length := readLen(data, pos+1, lenBytes)
	total := headerSize + length
	if len(data)-pos < total {
		return 0
	}
	*result = append(*result, data[pos:pos+total]...)
	return total
}

func readLen(data []byte, pos, size int) int {
	switch size {
	case 1:
		return int(data[pos])
	case 2:
		return (int(data[pos]) << 8) | int(data[pos+1])
	case 4:
		return (int(data[pos]) << 24) | (int(data[pos+1]) << 16) | (int(data[pos+2]) << 8) | int(data[pos+3])
	default:
		return 0
	}
}

// actionHash serialises action with msgpack, appends nonce + vaultAddress bytes,
// and returns the keccak256 hash. This is Step 1 of the L1 signing pipeline.
func actionHash(action any, vaultAddress string, nonce int64, expiresAfter *int64) []byte {
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	enc.UseCompactInts(true)
	if err := enc.Encode(action); err != nil {
		panic(fmt.Sprintf("hyperliquid: actionHash encode: %v", err))
	}
	data := convertStr16ToStr8(buf.Bytes())

	nonceBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(nonceBytes, uint64(nonce))
	data = append(data, nonceBytes...)

	if vaultAddress == "" {
		data = append(data, 0x00)
	} else {
		data = append(data, 0x01)
		data = append(data, addressToBytes(vaultAddress)...)
	}

	if expiresAfter != nil {
		data = append(data, 0x00)
		eaBytes := make([]byte, 8)
		binary.BigEndian.PutUint64(eaBytes, uint64(*expiresAfter))
		data = append(data, eaBytes...)
	}

	return crypto.Keccak256(data)
}

// constructPhantomAgent wraps the action hash into the phantom agent map used by EIP-712.
func constructPhantomAgent(hash []byte, isMainnet bool) map[string]any {
	source := "b" // testnet
	if isMainnet {
		source = "a"
	}
	return map[string]any{
		"source":       source,
		"connectionId": hash,
	}
}

func l1Payload(phantomAgent map[string]any) apitypes.TypedData {
	chainId := math.HexOrDecimal256(*big.NewInt(1337))
	return apitypes.TypedData{
		Domain: apitypes.TypedDataDomain{
			ChainId:           &chainId,
			Name:              "Exchange",
			Version:           "1",
			VerifyingContract: "0x0000000000000000000000000000000000000000",
		},
		Types: apitypes.Types{
			"Agent": []apitypes.Type{
				{Name: "source", Type: "string"},
				{Name: "connectionId", Type: "bytes32"},
			},
			"EIP712Domain": []apitypes.Type{
				{Name: "name", Type: "string"},
				{Name: "version", Type: "string"},
				{Name: "chainId", Type: "uint256"},
				{Name: "verifyingContract", Type: "address"},
			},
		},
		PrimaryType: "Agent",
		Message:     phantomAgent,
	}
}

// signInner produces a SignatureResult from an EIP-712 typed data payload.
func signInner(pk *ecdsa.PrivateKey, typedData apitypes.TypedData) (SignatureResult, error) {
	domainSep, err := typedData.HashStruct("EIP712Domain", typedData.Domain.Map())
	if err != nil {
		return SignatureResult{}, fmt.Errorf("hash domain: %w", err)
	}

	// Filter message to only declared type fields (Python eth_account compatibility).
	types := typedData.Types[typedData.PrimaryType]
	filtered := make(map[string]any, len(types))
	for _, t := range types {
		if val, ok := typedData.Message[t.Name]; ok {
			filtered[t.Name] = val
		}
	}
	msgHash, err := typedData.HashStruct(typedData.PrimaryType, filtered)
	if err != nil {
		return SignatureResult{}, fmt.Errorf("hash struct: %w", err)
	}

	raw := []byte{0x19, 0x01}
	raw = append(raw, domainSep...)
	raw = append(raw, msgHash...)
	digest := crypto.Keccak256Hash(raw)

	sig, err := crypto.Sign(digest.Bytes(), pk)
	if err != nil {
		return SignatureResult{}, fmt.Errorf("sign: %w", err)
	}

	r := new(big.Int).SetBytes(sig[:32])
	s := new(big.Int).SetBytes(sig[32:64])
	v := int(sig[64]) + 27

	return SignatureResult{
		R: hexutil.EncodeBig(r),
		S: hexutil.EncodeBig(s),
		V: v,
	}, nil
}

// signL1Action is the full L1 signing pipeline:
// msgpack → keccak256 → phantom agent → EIP-712 sign.
func signL1Action(pk *ecdsa.PrivateKey, action any, vaultAddress string, nonce int64, expiresAfter *int64, isMainnet bool) (SignatureResult, error) {
	hash := actionHash(action, vaultAddress, nonce, expiresAfter)
	phantomAgent := constructPhantomAgent(hash, isMainnet)
	typedData := l1Payload(phantomAgent)
	return signInner(pk, typedData)
}
