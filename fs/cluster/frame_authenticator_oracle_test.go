package cluster

import (
	"bytes"
	"crypto/hmac"
	"encoding/hex"
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"testing"
)

const frameOracleRetainedLimit = 64 << 10

func frameOracleFixture() rpcFrame {
	return rpcFrame{Version: 1, Type: "request", ClusterID: "oracle-cluster", NodeID: "oracle-node",
		ConnID: "oracle-connection", AccessKeyID: "oracle-ak", SecurityToken: "oracle-token",
		Sequence: 17, RequestID: "request-17", Method: "metadata.update", Deadline: -123456789,
		Payload: json.RawMessage(`{"value":"fixed payload"}`), Error: &RPCError{Code: "unavailable", Message: "oracle error"}}
}

// The retained legacy helper calls the original macFields streaming encoder,
// independently of the new authenticator's scratch, numeric buffers and state.
func frameOracleSignature(secret, direction string, frame rpcFrame) string {
	return hex.EncodeToString(legacyFrameMAC(secret, direction, frame))
}

func frameOracleInputSize(direction string, frame rpcFrame) int {
	code, message := "", ""
	if frame.Error != nil {
		code, message = frame.Error.Code, frame.Error.Message
	}
	fields := []string{"cpfs-rpc-v1-" + direction, strconv.Itoa(frame.Version), frame.Type,
		frame.ClusterID, frame.NodeID, frame.ConnID, frame.AccessKeyID, frame.SecurityToken,
		strconv.FormatUint(frame.Sequence, 10), frame.RequestID, frame.Method,
		strconv.FormatInt(frame.Deadline, 10), string(frame.Payload), code, message}
	size := 0
	for _, field := range fields {
		size += 8 + len(field)
	}
	return size
}

func TestFrameAuthenticatorLegacyOracleContinuousReuse(t *testing.T) {
	const secret, direction = "oracle-secret", "client"
	auth := newFrameAuthenticator(secret, direction)
	base := frameOracleFixture()
	empty := rpcFrame{}
	unicode := base
	unicode.Type, unicode.Method = "请求\x00", "写入/é/λ"
	unicode.SecurityToken = "令牌\x00\xff"
	unicode.Payload = json.RawMessage{'"', 0xff, 0xfe, '"'}
	unicode.Error = &RPCError{Code: "\xff", Message: "invalid\x00\xfe"}
	extreme := base
	extreme.Version, extreme.Sequence, extreme.Deadline = -int(^uint(0)>>1)-1, math.MaxUint64, math.MinInt64
	large := base
	large.Payload = bytes.Repeat([]byte("x"), 256<<10)
	noError := base
	noError.Error = nil
	emptyError := noError
	emptyError.Error = &RPCError{}
	frames := []rpcFrame{base, large, noError, empty, unicode, extreme, base, empty, noError, emptyError}
	var signed []rpcFrame
	var signatures []string
	for index, frame := range frames {
		payloadBefore := bytes.Clone(frame.Payload)
		want := frameOracleSignature(secret, direction, frame)
		if got := hex.EncodeToString(frameMAC(secret, direction, frame)); got != want {
			t.Fatalf("old frameMAC and streaming oracle disagree at frame %d", index)
		}
		auth.sign(&frame)
		if frame.Signature != want || !auth.valid(frame) || !validFrame(secret, direction, frame) {
			t.Fatalf("reused authenticator changed legacy wire bytes at frame %d", index)
		}
		if !bytes.Equal(frame.Payload, payloadBefore) {
			t.Fatalf("authenticator mutated caller payload at frame %d", index)
		}
		signed, signatures = append(signed, frame), append(signatures, frame.Signature)
		if cap(auth.scratch) > frameOracleRetainedLimit {
			t.Fatalf("retained scratch grew beyond 64KiB at frame %d: %d", index, cap(auth.scratch))
		}
	}
	// Later sign/verify calls overwrite every private work buffer. Previously
	// published strings must remain independently owned and independently valid.
	for round := 0; round < 64; round++ {
		frame := base
		frame.Sequence += uint64(round)
		auth.sign(&frame)
		if !auth.valid(frame) {
			t.Fatal("newly signed frame failed after repeated reuse")
		}
	}
	for index, frame := range signed {
		if frame.Signature != signatures[index] || !validFrame(secret, direction, frame) {
			t.Fatalf("published signature aliases later scratch/digest work at frame %d", index)
		}
	}
}

func TestFrameAuthenticatorOracleKeysAndDirections(t *testing.T) {
	for keyIndex, secret := range []string{"", "oracle-secret", "\x00\xff密钥", strings.Repeat("long-secret-", 100)} {
		for directionIndex, direction := range []string{"", "client", "server", "\x00\xff方向"} {
			t.Run(strconv.Itoa(keyIndex)+"/"+strconv.Itoa(directionIndex), func(t *testing.T) {
				auth := newFrameAuthenticator(secret, direction)
				frame := frameOracleFixture()
				want := frameOracleSignature(secret, direction, frame)
				auth.sign(&frame)
				if frame.Signature != want || !auth.valid(frame) {
					t.Fatal("key/direction bytes changed the legacy wire MAC")
				}
			})
		}
	}
}

func TestFrameAuthenticatorRejectsEverySignedFieldMutation(t *testing.T) {
	const secret, direction = "oracle-secret", "server"
	auth := newFrameAuthenticator(secret, direction)
	signed := frameOracleFixture()
	signed.Signature = frameOracleSignature(secret, direction, signed)
	mutations := []struct {
		name string
		edit func(*rpcFrame)
	}{
		{"version", func(f *rpcFrame) { f.Version++ }},
		{"type", func(f *rpcFrame) { f.Type += "x" }},
		{"cluster", func(f *rpcFrame) { f.ClusterID += "x" }},
		{"node", func(f *rpcFrame) { f.NodeID += "x" }},
		{"connection", func(f *rpcFrame) { f.ConnID += "x" }},
		{"access-key", func(f *rpcFrame) { f.AccessKeyID += "x" }},
		{"token", func(f *rpcFrame) { f.SecurityToken += "x" }},
		{"sequence", func(f *rpcFrame) { f.Sequence++ }},
		{"request", func(f *rpcFrame) { f.RequestID += "x" }},
		{"method", func(f *rpcFrame) { f.Method += "x" }},
		{"deadline", func(f *rpcFrame) { f.Deadline-- }},
		{"payload", func(f *rpcFrame) { f.Payload = append(bytes.Clone(f.Payload), ' ') }},
		{"error-code", func(f *rpcFrame) { f.Error = &RPCError{Code: f.Error.Code + "x", Message: f.Error.Message} }},
		{"error-message", func(f *rpcFrame) { f.Error = &RPCError{Code: f.Error.Code, Message: f.Error.Message + "x"} }},
		{"error-cleared", func(f *rpcFrame) { f.Error = nil }},
	}
	for _, mutation := range mutations {
		t.Run(mutation.name, func(t *testing.T) {
			changed := signed
			mutation.edit(&changed)
			if auth.valid(changed) || validFrame(secret, direction, changed) {
				t.Fatal("signed field modification accepted")
			}
			if !auth.valid(signed) {
				t.Fatal("failed verification poisoned subsequent authentic frame")
			}
		})
	}
	if newFrameAuthenticator(secret, "client").valid(signed) || newFrameAuthenticator("different-secret", direction).valid(signed) {
		t.Fatal("signature accepted under another key or direction")
	}
	// The original decoder accepts upper-case hex; preserve that behavior.
	upper := signed
	upper.Signature = strings.ToUpper(upper.Signature)
	if !validFrame(secret, direction, upper) || !auth.valid(upper) {
		t.Fatal("legacy uppercase hexadecimal signature rejected")
	}
	for _, signature := range []string{"", "0", "gg" + signed.Signature[2:], signed.Signature[:62], signed.Signature + "00", strings.Repeat("0", 64)} {
		changed := signed
		changed.Signature = signature
		if auth.valid(changed) {
			t.Fatal("malformed, truncated or incorrect signature accepted")
		}
		if !auth.valid(signed) {
			t.Fatal("malformed hex or incorrect MAC poisoned subsequent authentic frame")
		}
	}
}

func TestFrameAuthenticatorBoundsCompleteInputNotOnlyPayload(t *testing.T) {
	const secret, direction = "oracle-secret", "client"
	for _, delta := range []int{-1, 0, 1} {
		t.Run(strconv.Itoa(delta), func(t *testing.T) {
			frame := frameOracleFixture()
			frame.SecurityToken = ""
			frame.SecurityToken = strings.Repeat("t", frameOracleRetainedLimit+delta-frameOracleInputSize(direction, frame))
			if got := frameOracleInputSize(direction, frame); got != frameOracleRetainedLimit+delta {
				t.Fatalf("fixture size=%d, expected=%d", got, frameOracleRetainedLimit+delta)
			}
			auth := newFrameAuthenticator(secret, direction)
			auth.sign(&frame)
			if frame.Signature != frameOracleSignature(secret, direction, frame) || !auth.valid(frame) {
				t.Fatal("complete input threshold changed signature")
			}
			if cap(auth.scratch) > frameOracleRetainedLimit {
				t.Fatalf("complete input threshold retained %d bytes", cap(auth.scratch))
			}
		})
	}
	for _, kind := range []string{"token", "error", "payload"} {
		t.Run(kind, func(t *testing.T) {
			auth := newFrameAuthenticator(secret, direction)
			small := frameOracleFixture()
			auth.sign(&small)
			large := frameOracleFixture()
			switch kind {
			case "token":
				large.SecurityToken = strings.Repeat("t", 2<<20)
			case "error":
				large.Error = &RPCError{Code: strings.Repeat("c", 256<<10), Message: strings.Repeat("m", 2<<20)}
			case "payload":
				large.Payload = bytes.Repeat([]byte("p"), 2<<20)
			}
			large.Signature = frameOracleSignature(secret, direction, large)
			if !auth.valid(large) {
				t.Fatal("streaming verification disagrees with legacy oracle")
			}
			auth.sign(&large)
			if large.Signature != frameOracleSignature(secret, direction, large) {
				t.Fatal("streaming signing disagrees with legacy oracle")
			}
			if cap(auth.scratch) > frameOracleRetainedLimit {
				t.Fatalf("large %s retained %d bytes", kind, cap(auth.scratch))
			}
			small.Error = nil
			auth.sign(&small)
			if small.Signature != frameOracleSignature(secret, direction, small) || !auth.valid(small) {
				t.Fatal("large-to-small reuse retained previous error, bytes or hash state")
			}
		})
	}
}

func TestFrameAuthenticatorLargePayloadKeepsMetadataScratchBounded(t *testing.T) {
	auth := newFrameAuthenticator("oracle-secret", "client")
	frame := frameOracleFixture()
	frame.Payload = bytes.Repeat([]byte("p"), frameOracleRetainedLimit+1)
	auth.sign(&frame)
	if !auth.valid(frame) {
		t.Fatal("large payload signature did not verify")
	}
	if cap(auth.scratch) == 0 || cap(auth.scratch) > frameOracleRetainedLimit {
		t.Fatalf("large payload metadata scratch=%d, want bounded nonzero scratch", cap(auth.scratch))
	}
	frame.SecurityToken = strings.Repeat("t", 2<<20)
	auth.sign(&frame)
	if !auth.valid(frame) {
		t.Fatal("large metadata signature did not verify")
	}
	if cap(auth.scratch) > frameOracleRetainedLimit {
		t.Fatalf("large metadata retained scratch=%d", cap(auth.scratch))
	}
}

var frameOracleBenchmarkString string
var frameOracleBenchmarkBool bool

// Run with -run '^$' -bench '^BenchmarkFrameAuthenticatorFixedWork$'
// -benchtime=1000x -count=1. Three sizes x four methods = 12,000 measured
// operations. The guard also bounds accidental adaptive benchmark workloads.
func BenchmarkFrameAuthenticatorFixedWork(b *testing.B) {
	for _, size := range []int{512, 65536, 256 << 10} {
		frame := frameOracleFixture()
		frame.Payload = bytes.Repeat([]byte("p"), size)
		const secret, direction = "oracle-secret", "server"
		for _, method := range []string{"baseline-sign", "reuse-sign", "baseline-verify", "reuse-verify"} {
			b.Run(strconv.Itoa(size)+"/"+method, func(b *testing.B) {
				if b.N > 10000 {
					b.Fatal("bounded diagnostic benchmark requires explicit -benchtime=1000x (maximum 10000x)")
				}
				auth := newFrameAuthenticator(secret, direction)
				input := frame
				input.Signature = frameOracleSignature(secret, direction, input)
				wantSignature := input.Signature
				auth.sign(&input) // Warm reusable storage outside measurement.
				if input.Signature != wantSignature {
					b.Fatal("benchmark warmup changed the legacy signature")
				}
				b.ReportAllocs()
				b.SetBytes(int64(size))
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					switch method {
					case "baseline-sign":
						frameOracleBenchmarkString = hex.EncodeToString(frameMAC(secret, direction, input))
					case "reuse-sign":
						auth.sign(&input)
						frameOracleBenchmarkString = input.Signature
					case "baseline-verify":
						provided, err := hex.DecodeString(input.Signature)
						frameOracleBenchmarkBool = err == nil && hmac.Equal(provided, frameMAC(secret, direction, input))
					case "reuse-verify":
						frameOracleBenchmarkBool = auth.valid(input)
					}
				}
				b.StopTimer()
				if strings.HasSuffix(method, "verify") {
					if !frameOracleBenchmarkBool {
						b.Fatal("benchmark verification rejected the authentic frame")
					}
				} else if frameOracleBenchmarkString != wantSignature {
					b.Fatal("benchmark signing changed the independently verified signature")
				}
			})
		}
	}
}

func BenchmarkFrameAuthenticatorOversizedMetadata(b *testing.B) {
	frame := frameOracleFixture()
	frame.Error = &RPCError{Code: strings.Repeat("c", 256<<10), Message: strings.Repeat("m", 2<<20)}
	const secret, direction = "oracle-secret", "server"
	wantSignature := frameOracleSignature(secret, direction, frame)
	for _, method := range []string{"baseline-sign", "reuse-sign", "baseline-verify", "reuse-verify"} {
		b.Run(method, func(b *testing.B) {
			if b.N > 1000 {
				b.Fatal("bounded diagnostic benchmark requires explicit -benchtime=100x (maximum 1000x)")
			}
			auth := newFrameAuthenticator(secret, direction)
			input := frame
			input.Signature = wantSignature
			auth.sign(&input)
			if input.Signature != wantSignature || !auth.valid(input) {
				b.Fatal("benchmark warmup changed the legacy signature")
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(frame.Error.Code) + len(frame.Error.Message)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				switch method {
				case "baseline-sign":
					frameOracleBenchmarkString = frameOracleSignature(secret, direction, input)
				case "reuse-sign":
					auth.sign(&input)
					frameOracleBenchmarkString = input.Signature
				case "baseline-verify":
					provided, err := hex.DecodeString(input.Signature)
					frameOracleBenchmarkBool = err == nil && hmac.Equal(provided, legacyFrameMAC(secret, direction, input))
				case "reuse-verify":
					frameOracleBenchmarkBool = auth.valid(input)
				}
			}
			b.StopTimer()
			if strings.HasSuffix(method, "verify") {
				if !frameOracleBenchmarkBool {
					b.Fatal("benchmark verification rejected the authentic frame")
				}
			} else if frameOracleBenchmarkString != wantSignature {
				b.Fatal("benchmark signing changed the independently verified signature")
			}
		})
	}
}
