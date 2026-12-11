package cluster

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

// Identity is an approved offline principal. Expires is optional for long-term
// identities and required by callers returning temporary identities.
type Identity struct {
	Principal       string    `json:"principal"`
	SecretAccessKey string    `json:"secret_access_key"`
	Roles           []string  `json:"roles"`
	Expires         time.Time `json:"expires,omitempty"`
	NamespaceID     string    `json:"namespace_id,omitempty"`
	Revision        uint64    `json:"revision,omitempty"`
}

type Principal struct {
	ID          string
	AccessKeyID string
	Roles       []string
	NamespaceID string
	Revision    uint64
}

type RPCHandler func(context.Context, Principal, string, json.RawMessage) (any, error)
type Authenticator func(accessKeyID, securityToken string) (Identity, error)

type rpcResponseQueuedContextKey struct{}
type rpcResponseWrittenContextKey struct{}

// RPCResponseQueued returns a channel that closes after the response for the
// current RPC handler has been queued to the connection writer. Lifecycle
// callbacks that cancel their serving process after an accepted request can
// wait on this boundary without guessing a time delay. The channel is nil for
// handlers invoked outside an RPC server.
func RPCResponseQueued(ctx context.Context) <-chan struct{} {
	if ctx == nil {
		return nil
	}
	queued, _ := ctx.Value(rpcResponseQueuedContextKey{}).(<-chan struct{})
	return queued
}

func withRPCResponseQueued(ctx context.Context, queued <-chan struct{}) context.Context {
	return context.WithValue(ctx, rpcResponseQueuedContextKey{}, queued)
}

// RPCResponseWritten returns a channel that closes after the current RPC
// response has reached the connection writer and the write attempt has
// returned. Lifecycle callbacks that terminate their serving process after an
// accepted request must wait for this boundary; waiting only for
// RPCResponseQueued can close the listener before the writer sends the frame.
// The channel is nil for handlers invoked outside an RPC server.
func RPCResponseWritten(ctx context.Context) <-chan struct{} {
	if ctx == nil {
		return nil
	}
	written, _ := ctx.Value(rpcResponseWrittenContextKey{}).(<-chan struct{})
	return written
}

func withRPCResponseWritten(ctx context.Context, written <-chan struct{}) context.Context {
	return context.WithValue(ctx, rpcResponseWrittenContextKey{}, written)
}

type RPCServerConfig struct {
	ClusterID        string
	NodeID           string
	Keys             map[string]Identity
	Authenticate     Authenticator
	Handler          RPCHandler
	MaxMessageBytes  int64
	MaxInflight      int
	MaxConnections   int
	WriteQueue       int
	HandshakeTimeout time.Duration
	WriteTimeout     time.Duration
	MaxCallDuration  time.Duration
	PingInterval     time.Duration
}

type RPCClientConfig struct {
	ClusterID        string
	NodeID           string // Empty accepts the authenticated server's node identity.
	AccessKeyID      string
	SecretAccessKey  string
	SecurityToken    string
	HTTPClient       *http.Client
	MaxMessageBytes  int64
	MaxInflight      int
	WriteQueue       int
	HandshakeTimeout time.Duration
	WriteTimeout     time.Duration
	PingInterval     time.Duration
}

type rpcFrame struct {
	Version       int             `json:"version"`
	Type          string          `json:"type"`
	ClusterID     string          `json:"cluster_id,omitempty"`
	NodeID        string          `json:"node_id,omitempty"`
	ConnID        string          `json:"conn_id,omitempty"`
	AccessKeyID   string          `json:"access_key_id,omitempty"`
	SecurityToken string          `json:"security_token,omitempty"`
	Sequence      uint64          `json:"seq"`
	RequestID     string          `json:"request_id,omitempty"`
	Method        string          `json:"method,omitempty"`
	Deadline      int64           `json:"deadline,omitempty"`
	Payload       json.RawMessage `json:"payload,omitempty"`
	Error         *RPCError       `json:"error,omitempty"`
	Signature     string          `json:"signature,omitempty"`
}

const frameMACAssemblePayloadLimit = 64 << 10

func frameMAC(secret, direction string, f rpcFrame) []byte {
	var code, message string
	if f.Error != nil {
		code, message = f.Error.Code, f.Error.Message
	}
	// Keep large payloads streaming through the HMAC instead of duplicating a
	// multi-megabyte RawMessage in the assembled buffer. Metadata RPCs are
	// normally small and use the allocation-saving path below; bounded large
	// frames retain the old memory profile and exact wire order.
	if len(f.Payload) > frameMACAssemblePayloadLimit {
		return macFields(secret, "cpfs-rpc-v1-"+direction,
			[]byte(strconv.Itoa(f.Version)), []byte(f.Type), []byte(f.ClusterID), []byte(f.NodeID), []byte(f.ConnID),
			[]byte(f.AccessKeyID), []byte(f.SecurityToken), []byte(strconv.FormatUint(f.Sequence, 10)),
			[]byte(f.RequestID), []byte(f.Method), []byte(strconv.FormatInt(f.Deadline, 10)), f.Payload, []byte(code), []byte(message))
	}
	label := "cpfs-rpc-v1-" + direction
	var versionBuf [20]byte
	version := strconv.AppendInt(versionBuf[:0], int64(f.Version), 10)
	var sequenceBuf [20]byte
	sequence := strconv.AppendUint(sequenceBuf[:0], f.Sequence, 10)
	var deadlineBuf [20]byte
	deadline := strconv.AppendInt(deadlineBuf[:0], f.Deadline, 10)

	// Keep the exact macFields length-prefixed wire order while assembling one
	// input buffer. The old implementation converted every text and numeric
	// field to a separate []byte before hashing; RPC framing is frequent enough
	// that those short-lived conversions show up in Meta CPU profiles.
	inputSize := 8 + len(label)
	for _, field := range []string{f.Type, f.ClusterID, f.NodeID, f.ConnID, f.AccessKeyID, f.SecurityToken, f.RequestID, f.Method, code, message} {
		inputSize += 8 + len(field)
	}
	for _, field := range [][]byte{version, sequence, deadline, f.Payload} {
		inputSize += 8 + len(field)
	}
	input := make([]byte, 0, inputSize)
	input = appendMACStringField(input, label)
	input = appendMACBytesField(input, version)
	input = appendMACStringField(input, f.Type)
	input = appendMACStringField(input, f.ClusterID)
	input = appendMACStringField(input, f.NodeID)
	input = appendMACStringField(input, f.ConnID)
	input = appendMACStringField(input, f.AccessKeyID)
	input = appendMACStringField(input, f.SecurityToken)
	input = appendMACBytesField(input, sequence)
	input = appendMACStringField(input, f.RequestID)
	input = appendMACStringField(input, f.Method)
	input = appendMACBytesField(input, deadline)
	input = appendMACBytesField(input, f.Payload)
	input = appendMACStringField(input, code)
	input = appendMACStringField(input, message)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(input)
	return mac.Sum(nil)
}

func appendMACStringField(dst []byte, field string) []byte {
	var length [8]byte
	binary.BigEndian.PutUint64(length[:], uint64(len(field)))
	dst = append(dst, length[:]...)
	return append(dst, field...)
}

func appendMACBytesField(dst, field []byte) []byte {
	var length [8]byte
	binary.BigEndian.PutUint64(length[:], uint64(len(field)))
	dst = append(dst, length[:]...)
	return append(dst, field...)
}

func signFrame(secret, direction string, f *rpcFrame) {
	f.Signature = hex.EncodeToString(frameMAC(secret, direction, *f))
}
func validFrame(secret, direction string, f rpcFrame) bool {
	provided, err := hex.DecodeString(f.Signature)
	return err == nil && hmac.Equal(provided, frameMAC(secret, direction, f))
}

func normalizedBounds(message int64, inflight, queue int, writeTimeout, ping time.Duration) (int64, int, int, time.Duration, time.Duration, error) {
	if message == 0 {
		message = 4 << 20
	}
	if inflight == 0 {
		inflight = 64
	}
	if queue == 0 {
		queue = 64
	}
	if writeTimeout == 0 {
		writeTimeout = 10 * time.Second
	}
	if ping == 0 {
		ping = 20 * time.Second
	}
	if message < 1024 || message > 64<<20 || inflight < 1 || inflight > 4096 || queue < 1 || queue > 4096 || writeTimeout <= 0 || ping <= 0 {
		return 0, 0, 0, 0, 0, errors.New("invalid RPC resource limits")
	}
	return message, inflight, queue, writeTimeout, ping, nil
}

// RPCServer owns upgraded connections, not the enclosing HTTP server/listener.
// Its handler must honor context cancellation so Close can drain it.
type rpcOutbound struct {
	frame            rpcFrame
	payloadValidated bool
	// sizeValidated records a conservative max-sequence/max-signature size
	// check for this immutable connection configuration. The writer's real
	// sequence can only make the frame smaller, so it can skip the duplicate
	// calculation while retaining the final websocket size limit.
	sizeValidated bool
	// Server responses transfer the active-call slot to the writer. Retire it
	// before exposing the response, after acquiring bounded queue capacity.
	beforeWrite func()
	// afterWrite runs after the writer's write attempt returns. It is used by
	// lifecycle bridges that must keep the serving process alive until the
	// response has reached the socket writer.
	afterWrite func()
}

type RPCServer struct {
	cfg        RPCServerConfig
	mu         sync.Mutex
	closed     bool
	conns      map[*websocket.Conn]context.CancelFunc
	wg         sync.WaitGroup
	closeOnce  sync.Once
	closedDone chan struct{}
	// Test observers are installed before serving; nil in production.
	afterResponseQueued func(string)
	afterCallFinished   func(string)
}

func NewRPCServer(cfg RPCServerConfig) (*RPCServer, error) {
	if cfg.ClusterID == "" || cfg.NodeID == "" || cfg.Handler == nil {
		return nil, errors.New("cluster, node and RPC handler are required")
	}
	var err error
	cfg.MaxMessageBytes, cfg.MaxInflight, cfg.WriteQueue, cfg.WriteTimeout, cfg.PingInterval, err = normalizedBounds(cfg.MaxMessageBytes, cfg.MaxInflight, cfg.WriteQueue, cfg.WriteTimeout, cfg.PingInterval)
	if err != nil {
		return nil, err
	}
	if cfg.HandshakeTimeout == 0 {
		cfg.HandshakeTimeout = 5 * time.Second
	}
	if cfg.MaxCallDuration == 0 {
		cfg.MaxCallDuration = 2 * time.Minute
	}
	if cfg.MaxConnections == 0 {
		cfg.MaxConnections = 128
	}
	if cfg.HandshakeTimeout <= 0 || cfg.MaxCallDuration <= 0 || cfg.MaxConnections < 1 {
		return nil, errors.New("invalid RPC connection limits")
	}
	keys := make(map[string]Identity, len(cfg.Keys))
	for id, identity := range cfg.Keys {
		if id == "" || identity.Principal == "" || len(identity.SecretAccessKey) < 32 {
			return nil, errors.New("invalid RPC identity")
		}
		identity.Roles = append([]string(nil), identity.Roles...)
		keys[id] = identity
	}
	cfg.Keys = keys
	if len(keys) == 0 && cfg.Authenticate == nil {
		return nil, errors.New("RPC authentication is required")
	}
	return &RPCServer{cfg: cfg, conns: make(map[*websocket.Conn]context.CancelFunc), closedDone: make(chan struct{})}, nil
}

func (s *RPCServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	s.mu.Lock()
	unavailable := s.closed || len(s.conns) >= s.cfg.MaxConnections
	s.mu.Unlock()
	if unavailable {
		http.Error(w, "RPC connection capacity unavailable", http.StatusServiceUnavailable)
		return
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{CompressionMode: websocket.CompressionDisabled})
	if err != nil {
		return
	}
	conn.SetReadLimit(s.cfg.MaxMessageBytes)
	ctx, cancel := context.WithCancel(r.Context())
	s.mu.Lock()
	if s.closed || len(s.conns) >= s.cfg.MaxConnections {
		s.mu.Unlock()
		cancel()
		_ = conn.CloseNow()
		return
	}
	s.conns[conn] = cancel
	s.wg.Add(1)
	s.mu.Unlock()
	defer func() {
		cancel()
		_ = conn.CloseNow()
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		s.wg.Done()
	}()
	s.serveConnection(ctx, cancel, conn)
}

func readFrame(ctx context.Context, conn *websocket.Conn, max int64) (rpcFrame, error) {
	return newRPCFrameReader().read(ctx, conn, max)
}

func writeFrame(ctx context.Context, conn *websocket.Conn, max int64, f rpcFrame) error {
	data, err := json.Marshal(f)
	if err != nil {
		return err
	}
	if int64(len(data)) > max {
		return Error(CodeResourceExhausted, "RPC message exceeds size limit")
	}
	return conn.Write(ctx, websocket.MessageText, data)
}

// rpcFrameReader owns one read buffer for one connection loop. websocket.Read
// allocates by calling io.ReadAll, while wsjson's reusable pool is internal to
// the dependency. Reading through Conn.Reader preserves the dependency's
// message framing and read limit while letting rpcFrame reuse the exact buffer
// that json.Unmarshal consumes. The buffer is trimmed after an abnormally large
// frame so a temporary payload does not remain pinned for the connection's life.
type rpcFrameReader struct {
	buffer bytes.Buffer
}

const rpcFrameReaderRetainedLimit = 64 << 10

func newRPCFrameReader() *rpcFrameReader { return &rpcFrameReader{} }

func (r *rpcFrameReader) read(ctx context.Context, conn *websocket.Conn, max int64) (f rpcFrame, err error) {
	defer r.trim()
	typ, reader, err := conn.Reader(ctx)
	if err != nil {
		return f, err
	}
	if typ != websocket.MessageText {
		// Conn.Read consumed the complete message before rejecting a non-text
		// frame. Keep that framing behavior when reading through Conn.Reader so
		// the next frame remains addressable until the caller closes the
		// connection.
		if _, err = io.Copy(io.Discard, reader); err != nil {
			return f, err
		}
		return f, errors.New("invalid RPC message")
	}
	r.buffer.Reset()
	if _, err = r.buffer.ReadFrom(reader); err != nil {
		return f, err
	}
	data := r.buffer.Bytes()
	if int64(len(data)) > max {
		return f, errors.New("invalid RPC message")
	}
	if err = json.Unmarshal(data, &f); err != nil {
		return f, err
	}
	if f.Version != ProtocolVersion {
		return f, errors.New("unsupported RPC protocol")
	}
	return f, nil
}

func (r *rpcFrameReader) trim() {
	if r.buffer.Cap() > rpcFrameReaderRetainedLimit {
		r.buffer = bytes.Buffer{}
	}
}

// rpcFrameWriter owns one encoder and its backing buffer for one connection
// writer loop. websocket.Conn.Write consumes the message before returning, so
// the next loop iteration may safely reset and reuse the buffer. Keeping this
// storage at the connection boundary avoids allocating a fresh JSON frame for
// every authenticated response while preserving encoding/json's exact wire
// escaping and field order.
type rpcFrameWriter struct {
	buffer  bytes.Buffer
	encoder *json.Encoder
}

const rpcFrameWriterRetainedLimit = 64 << 10

func newRPCFrameWriter() *rpcFrameWriter {
	w := &rpcFrameWriter{}
	w.encoder = json.NewEncoder(&w.buffer)
	return w
}

func (w *rpcFrameWriter) encode(f rpcFrame) ([]byte, error) {
	return w.encodeValidated(f, false)
}

// encodeValidated uses the exact canonical JSON layout for frames whose string
// fields need no escaping and whose payload is already canonical JSON. The
// connection writer obtains that guarantee from the private outbound queue: a
// payload prepared successfully by json.Marshal is compact and already has the
// encoding/json escaping contract applied. Any other frame falls back to the
// existing encoder, so protocol compatibility does not depend on this fast path.
func (w *rpcFrameWriter) encodeValidated(f rpcFrame, payloadValidated bool) ([]byte, error) {
	if data, ok := w.encodeFast(f, payloadValidated); ok {
		return data, nil
	}
	w.buffer.Reset()
	if err := w.encoder.Encode(f); err != nil {
		return nil, err
	}
	data := w.buffer.Bytes()
	// Encoder.Encode appends exactly one newline; websocket frames have no
	// trailing newline in the established wire format.
	if len(data) != 0 && data[len(data)-1] == '\n' {
		data = data[:len(data)-1]
	}
	return data, nil
}

func (w *rpcFrameWriter) encodeFast(f rpcFrame, payloadValidated bool) ([]byte, bool) {
	size, ok := fastFrameSizeForPayload(f, payloadValidated)
	if !ok {
		return nil, false
	}
	w.buffer.Reset()
	w.buffer.Grow(size)
	data := w.buffer.AvailableBuffer()
	data = append(data, `{"version":`...)
	data = strconv.AppendInt(data, int64(f.Version), 10)
	data = append(data, `,"type":"`...)
	data = append(data, f.Type...)
	data = append(data, '"')
	if f.ClusterID != "" {
		data = append(data, `,"cluster_id":"`...)
		data = append(data, f.ClusterID...)
		data = append(data, '"')
	}
	if f.NodeID != "" {
		data = append(data, `,"node_id":"`...)
		data = append(data, f.NodeID...)
		data = append(data, '"')
	}
	if f.ConnID != "" {
		data = append(data, `,"conn_id":"`...)
		data = append(data, f.ConnID...)
		data = append(data, '"')
	}
	if f.AccessKeyID != "" {
		data = append(data, `,"access_key_id":"`...)
		data = append(data, f.AccessKeyID...)
		data = append(data, '"')
	}
	if f.SecurityToken != "" {
		data = append(data, `,"security_token":"`...)
		data = append(data, f.SecurityToken...)
		data = append(data, '"')
	}
	data = append(data, `,"seq":`...)
	data = strconv.AppendUint(data, f.Sequence, 10)
	if f.RequestID != "" {
		data = append(data, `,"request_id":"`...)
		data = append(data, f.RequestID...)
		data = append(data, '"')
	}
	if f.Method != "" {
		data = append(data, `,"method":"`...)
		data = append(data, f.Method...)
		data = append(data, '"')
	}
	if f.Deadline != 0 {
		data = append(data, `,"deadline":`...)
		data = strconv.AppendInt(data, f.Deadline, 10)
	}
	if len(f.Payload) != 0 {
		data = append(data, `,"payload":`...)
		data = append(data, f.Payload...)
	}
	if f.Error != nil {
		data = append(data, `,"error":{"code":"`...)
		data = append(data, f.Error.Code...)
		data = append(data, `","message":"`...)
		data = append(data, f.Error.Message...)
		data = append(data, `"}`...)
	}
	if f.Signature != "" {
		data = append(data, `,"signature":"`...)
		data = append(data, f.Signature...)
		data = append(data, '"')
	}
	data = append(data, '}')
	w.buffer.Write(data)
	return w.buffer.Bytes(), true
}

func (w *rpcFrameWriter) trim() {
	if w.buffer.Cap() <= rpcFrameWriterRetainedLimit {
		return
	}
	w.buffer = bytes.Buffer{}
	w.encoder = json.NewEncoder(&w.buffer)
}

func writeFrameBuffered(ctx context.Context, conn *websocket.Conn, max int64, f rpcFrame, payloadValidated bool, writer *rpcFrameWriter) error {
	defer writer.trim()
	data, err := writer.encodeValidated(f, payloadValidated)
	if err != nil {
		return err
	}
	if int64(len(data)) > max {
		return Error(CodeResourceExhausted, "RPC message exceeds size limit")
	}
	return conn.Write(ctx, websocket.MessageText, data)
}

func fitsFrame(max int64, f rpcFrame, clusterID, nodeID, connID string) bool {
	return fitsFrameForPayload(max, f, clusterID, nodeID, connID, false)
}

func fitsFrameKnownPayload(max int64, f rpcFrame, clusterID, nodeID, connID string) bool {
	return fitsFrameForPayload(max, f, clusterID, nodeID, connID, true)
}

func fitsFrameForPayload(max int64, f rpcFrame, clusterID, nodeID, connID string, payloadValidated bool) bool {
	f.Version, f.ClusterID, f.NodeID, f.ConnID = ProtocolVersion, clusterID, nodeID, connID
	f.Sequence, f.Signature = math.MaxUint64, strings.Repeat("0", 64)
	if size, ok := fastFrameSizeForPayload(f, payloadValidated); ok {
		return int64(size) <= max
	}
	data, err := json.Marshal(f)
	return err == nil && int64(len(data)) <= max
}

// fastFrameSize computes the exact encoding/json size for the common RPC
// frame, whose authenticated identity and method strings are printable ASCII.
// RawMessage payloads are already JSON and are embedded without another
// escaping pass. Frames containing characters that encoding/json escapes use
// the existing marshal path so the size guard remains conservative.
func fastFrameSize(f rpcFrame) (int, bool) {
	return fastFrameSizeForPayload(f, false)
}

func fastFrameSizeKnownPayload(f rpcFrame) (int, bool) {
	return fastFrameSizeForPayload(f, true)
}

func fastFrameSizeForPayload(f rpcFrame, payloadValidated bool) (int, bool) {
	if len(f.Payload) != 0 && !payloadValidated {
		if !json.Valid(f.Payload) || !compactJSONPayload(f.Payload) {
			return 0, false
		}
	}
	if !simpleJSONString(f.Type) || !simpleJSONString(f.ClusterID) || !simpleJSONString(f.NodeID) ||
		!simpleJSONString(f.ConnID) || !simpleJSONString(f.AccessKeyID) || !simpleJSONString(f.SecurityToken) ||
		!simpleJSONString(f.RequestID) || !simpleJSONString(f.Method) || !simpleJSONString(f.Signature) {
		return 0, false
	}
	if f.Error != nil && (!simpleJSONString(f.Error.Code) || !simpleJSONString(f.Error.Message)) {
		return 0, false
	}
	size := 1 // opening {
	first := true
	add := func(field string, value int) {
		if !first {
			size++
		}
		first = false
		size += len(field) + value
	}
	add(`"version":`, decimalUintSize(uint64(f.Version)))
	add(`"type":`, len(f.Type)+2)
	if f.ClusterID != "" {
		add(`"cluster_id":`, len(f.ClusterID)+2)
	}
	if f.NodeID != "" {
		add(`"node_id":`, len(f.NodeID)+2)
	}
	if f.ConnID != "" {
		add(`"conn_id":`, len(f.ConnID)+2)
	}
	if f.AccessKeyID != "" {
		add(`"access_key_id":`, len(f.AccessKeyID)+2)
	}
	if f.SecurityToken != "" {
		add(`"security_token":`, len(f.SecurityToken)+2)
	}
	add(`"seq":`, decimalUintSize(f.Sequence))
	if f.RequestID != "" {
		add(`"request_id":`, len(f.RequestID)+2)
	}
	if f.Method != "" {
		add(`"method":`, len(f.Method)+2)
	}
	if f.Deadline != 0 {
		add(`"deadline":`, decimalIntSize(f.Deadline))
	}
	if len(f.Payload) != 0 {
		add(`"payload":`, len(f.Payload))
	}
	if f.Error != nil {
		errorSize := 1 + len(`"code":`) + len(f.Error.Code) + 2 + len(`,"message":`) + len(f.Error.Message) + 2 + 1
		add(`"error":`, errorSize)
	}
	if f.Signature != "" {
		add(`"signature":`, len(f.Signature)+2)
	}
	return size + 1, true // closing }
}

// compactJSONPayload reports whether encoding/json can embed a RawMessage
// without changing its length. The standard encoder removes insignificant
// whitespace and HTML-escapes selected characters inside strings; any such
// input takes the conservative marshal path above. The fast path is therefore
// exact rather than merely an upper bound that could reject a fitting frame.
func compactJSONPayload(payload []byte) bool {
	inString, escaped := false, false
	for _, c := range payload {
		if inString {
			if escaped {
				escaped = false
				continue
			}
			switch c {
			case '\\':
				escaped = true
			case '"':
				inString = false
			case '<', '>', '&':
				return false
			}
			if c >= 0x80 {
				return false
			}
			continue
		}
		switch c {
		case '"':
			inString = true
		case ' ', '\t', '\r', '\n', '<', '>', '&':
			return false
		}
		if c >= 0x80 {
			return false
		}
	}
	return !inString && !escaped
}

func simpleJSONString(value string) bool {
	for i := 0; i < len(value); i++ {
		if value[i] < 0x20 || value[i] > 0x7e || value[i] == '"' || value[i] == '\\' || value[i] == '<' || value[i] == '>' || value[i] == '&' {
			return false
		}
	}
	return true
}

func decimalUintSize(value uint64) int {
	var buf [20]byte
	return len(strconv.AppendUint(buf[:0], value, 10))
}

func decimalIntSize(value int64) int {
	var buf [20]byte
	return len(strconv.AppendInt(buf[:0], value, 10))
}

func (s *RPCServer) serveConnection(ctx context.Context, cancel context.CancelFunc, conn *websocket.Conn) {
	connID, err := NewSecret()
	if err != nil {
		return
	}
	hello := rpcFrame{Version: ProtocolVersion, Type: "hello", ClusterID: s.cfg.ClusterID, NodeID: s.cfg.NodeID, ConnID: connID}
	handshake, stopHandshake := context.WithTimeout(ctx, s.cfg.HandshakeTimeout)
	defer stopHandshake()
	if err := writeFrame(handshake, conn, s.cfg.MaxMessageBytes, hello); err != nil {
		return
	}
	auth, err := readFrame(handshake, conn, s.cfg.MaxMessageBytes)
	if err != nil {
		return
	}
	identity, ok := s.cfg.Keys[auth.AccessKeyID]
	if !ok && s.cfg.Authenticate != nil {
		identity, err = s.cfg.Authenticate(auth.AccessKeyID, auth.SecurityToken)
		ok = err == nil
	}
	if !ok || identity.Principal == "" || len(identity.SecretAccessKey) < 32 || !identity.Expires.IsZero() && !time.Now().Before(identity.Expires) || auth.Type != "auth" || auth.Sequence != 1 || auth.ConnID != connID || auth.ClusterID != s.cfg.ClusterID || auth.NodeID != s.cfg.NodeID || !validFrame(identity.SecretAccessKey, "client", auth) {
		return
	}
	principal := Principal{ID: identity.Principal, AccessKeyID: auth.AccessKeyID, Roles: append([]string(nil), identity.Roles...), NamespaceID: identity.NamespaceID, Revision: identity.Revision}
	ready := rpcFrame{Version: ProtocolVersion, Type: "ready", ClusterID: s.cfg.ClusterID, NodeID: s.cfg.NodeID, ConnID: connID, Sequence: 1}
	signFrame(identity.SecretAccessKey, "server", &ready)
	if err := writeFrame(handshake, conn, s.cfg.MaxMessageBytes, ready); err != nil {
		return
	}
	stopHandshake()

	out := make(chan rpcOutbound, s.cfg.WriteQueue)
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		runWriter(ctx, cancel, conn, out, s.cfg.MaxMessageBytes, s.cfg.WriteTimeout, s.cfg.PingInterval, identity.SecretAccessKey, "server", s.cfg.ClusterID, s.cfg.NodeID, connID, 1)
	}()
	var handlers sync.WaitGroup
	var activeMu sync.Mutex
	active := make(map[string]context.CancelFunc)
	defer func() {
		cancel()
		_ = conn.CloseNow()
		activeMu.Lock()
		for _, stop := range active {
			stop()
		}
		activeMu.Unlock()
		handlers.Wait()
		<-writerDone
	}()
	respond := func(item rpcOutbound) bool {
		select {
		case out <- item:
			return true
		case <-ctx.Done():
			return false
		}
	}
	lastSeq := uint64(1)
	verifier := newFrameAuthenticator(identity.SecretAccessKey, "client")
	reader := newRPCFrameReader()
	for {
		f, err := reader.read(ctx, conn, s.cfg.MaxMessageBytes)
		if err != nil {
			return
		}
		if f.ConnID != connID || f.ClusterID != s.cfg.ClusterID || f.NodeID != s.cfg.NodeID || f.Sequence <= lastSeq || !verifier.valid(f) {
			return
		}
		lastSeq = f.Sequence
		if !identity.Expires.IsZero() && !time.Now().Before(identity.Expires) {
			return
		}
		if f.Type == "cancel" {
			activeMu.Lock()
			stop := active[f.RequestID]
			activeMu.Unlock()
			if stop != nil {
				stop()
			}
			continue
		}
		if f.Type != "request" || f.RequestID == "" || len(f.RequestID) > 128 || f.Method == "" || len(f.Method) > 256 {
			return
		}
		activeMu.Lock()
		if _, duplicate := active[f.RequestID]; duplicate {
			activeMu.Unlock()
			return
		}
		if len(active) >= s.cfg.MaxInflight {
			activeMu.Unlock()
			respond(rpcOutbound{frame: rpcFrame{Type: "response", RequestID: f.RequestID, Error: Error(CodeResourceExhausted, "RPC inflight limit reached")}})
			continue
		}
		deadline := time.Now().Add(s.cfg.MaxCallDuration)
		if f.Deadline != 0 && time.Unix(0, f.Deadline).Before(deadline) {
			deadline = time.Unix(0, f.Deadline)
		}
		callCtx, stop := context.WithDeadline(ctx, deadline)
		responseQueued := make(chan struct{})
		callCtx = withRPCResponseQueued(callCtx, (<-chan struct{})(responseQueued))
		responseWritten := make(chan struct{})
		callCtx = withRPCResponseWritten(callCtx, (<-chan struct{})(responseWritten))
		active[f.RequestID] = stop
		activeMu.Unlock()
		handlers.Add(1)
		go func(f rpcFrame) {
			defer handlers.Done()
			requestID := f.RequestID
			retire := func() {
				stop()
				activeMu.Lock()
				delete(active, requestID)
				activeMu.Unlock()
			}
			queued := false
			defer func() {
				// A successful enqueue gives the writer sole ownership of retire.
				// A late handler exit must not delete a reused request ID.
				if !queued {
					retire()
				}
				if s.afterCallFinished != nil {
					s.afterCallFinished(f.RequestID)
				}
			}()
			var result any
			err := callCtx.Err()
			if err == nil {
				callPrincipal := principal
				callPrincipal.Roles = append([]string(nil), principal.Roles...)
				result, err = s.cfg.Handler(callCtx, callPrincipal, f.Method, f.Payload)
			}
			response := rpcFrame{Type: "response", RequestID: f.RequestID}
			if err != nil {
				response.Error = rpcFailure(err)
			} else {
				response.Payload, err = json.Marshal(result)
				if err != nil {
					response.Error = rpcFailure(err)
				}
			}
			// Oversize results become a bounded error without tearing down other RPCs.
			fits := fitsFrameKnownPayload(s.cfg.MaxMessageBytes, response, s.cfg.ClusterID, s.cfg.NodeID, connID)
			if err != nil {
				fits = fitsFrame(s.cfg.MaxMessageBytes, response, s.cfg.ClusterID, s.cfg.NodeID, connID)
			}
			if !fits {
				response.Payload = nil
				response.Error = Error(CodeResourceExhausted, "RPC response exceeds size limit")
			}
			queued = respond(rpcOutbound{frame: response, payloadValidated: err == nil, sizeValidated: fits, beforeWrite: retire, afterWrite: func() { close(responseWritten) }})
			close(responseQueued)
			if !queued {
				close(responseWritten)
			}
			if queued && s.afterResponseQueued != nil {
				s.afterResponseQueued(f.RequestID)
			}
		}(f)
	}
}

func rpcFailure(err error) *RPCError {
	var remote *RPCError
	if errors.As(err, &remote) {
		return remote
	}
	if errors.Is(err, context.Canceled) {
		return Error(CodeCanceled, "request canceled")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return Error(CodeDeadlineExceeded, "request deadline exceeded")
	}
	return Error(CodeInternal, err.Error())
}

func runWriter(ctx context.Context, cancel context.CancelFunc, conn *websocket.Conn, out <-chan rpcOutbound, max int64, timeout, ping time.Duration, secret, direction, cluster, node, connID string, seq uint64) {
	defer cancel()
	signer := newFrameAuthenticator(secret, direction)
	frameWriter := newRPCFrameWriter()
	ticker := time.NewTicker(ping)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case item := <-out:
			f := item.frame
			seq++
			f.Version = ProtocolVersion
			f.ClusterID = cluster
			f.NodeID = node
			f.ConnID = connID
			f.Sequence = seq
			signer.sign(&f)
			writeCtx, stop := context.WithTimeout(ctx, timeout)
			if !item.sizeValidated && !fitsFrameForPayload(max, f, cluster, node, connID, item.payloadValidated) {
				stop()
				if item.afterWrite != nil {
					item.afterWrite()
				}
				_ = conn.CloseNow()
				return
			}
			if item.beforeWrite != nil {
				item.beforeWrite()
			}
			err := writeFrameBuffered(writeCtx, conn, max, f, item.payloadValidated, frameWriter)
			stop()
			if item.afterWrite != nil {
				item.afterWrite()
			}
			if err != nil {
				_ = conn.CloseNow()
				return
			}
		case <-ticker.C:
			pingCtx, stop := context.WithTimeout(ctx, timeout)
			err := conn.Ping(pingCtx)
			stop()
			if err != nil {
				_ = conn.CloseNow()
				return
			}
		}
	}
}

func (s *RPCServer) Close(ctx context.Context) error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		conns := make(map[*websocket.Conn]context.CancelFunc, len(s.conns))
		for conn, cancel := range s.conns {
			conns[conn] = cancel
		}
		s.mu.Unlock()
		for conn, cancel := range conns {
			cancel()
			_ = conn.CloseNow()
		}
		go func() { s.wg.Wait(); close(s.closedDone) }()
	})
	select {
	case <-s.closedDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type rpcReply struct {
	payload json.RawMessage
	err     error
}

// RPCClient owns its WebSocket and background loops. It does not reconnect or
// retry operations: a failed call may already have committed at the server.
type RPCClient struct {
	cfg            RPCClientConfig
	conn           *websocket.Conn
	ctx            context.Context
	cancel         context.CancelFunc
	connID, nodeID string
	out            chan rpcOutbound
	slots          chan struct{}
	next           atomic.Uint64
	mu             sync.Mutex
	pending        map[string]chan rpcReply
	failure        error
	wg             sync.WaitGroup
	closed         chan struct{}
}

func DialRPC(ctx context.Context, endpoint string, cfg RPCClientConfig) (*RPCClient, error) {
	if cfg.ClusterID == "" || cfg.AccessKeyID == "" || len(cfg.SecretAccessKey) < 32 {
		return nil, errors.New("cluster and valid RPC credentials are required")
	}
	var err error
	cfg.MaxMessageBytes, cfg.MaxInflight, cfg.WriteQueue, cfg.WriteTimeout, cfg.PingInterval, err = normalizedBounds(cfg.MaxMessageBytes, cfg.MaxInflight, cfg.WriteQueue, cfg.WriteTimeout, cfg.PingInterval)
	if err != nil {
		return nil, err
	}
	if cfg.HandshakeTimeout == 0 {
		cfg.HandshakeTimeout = 5 * time.Second
	}
	if cfg.HandshakeTimeout <= 0 {
		return nil, errors.New("invalid handshake timeout")
	}
	if strings.HasPrefix(endpoint, "http://") {
		endpoint = "ws://" + strings.TrimPrefix(endpoint, "http://")
	} else if strings.HasPrefix(endpoint, "https://") {
		endpoint = "wss://" + strings.TrimPrefix(endpoint, "https://")
	}
	if cfg.HTTPClient == nil {
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.Proxy = nil
		transport.DisableCompression = true
		cfg.HTTPClient = &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	handshake, stop := context.WithTimeout(ctx, cfg.HandshakeTimeout)
	defer stop()
	conn, _, err := websocket.Dial(handshake, endpoint, &websocket.DialOptions{HTTPClient: cfg.HTTPClient, CompressionMode: websocket.CompressionDisabled})
	if err != nil {
		return nil, err
	}
	conn.SetReadLimit(cfg.MaxMessageBytes)
	fail := func(err error) (*RPCClient, error) { _ = conn.CloseNow(); return nil, err }
	hello, err := readFrame(handshake, conn, cfg.MaxMessageBytes)
	if err != nil {
		return fail(err)
	}
	if hello.Type != "hello" || hello.ClusterID != cfg.ClusterID || hello.ConnID == "" || hello.NodeID == "" || cfg.NodeID != "" && hello.NodeID != cfg.NodeID {
		return fail(Error(CodeUnauthenticated, "unexpected RPC server identity"))
	}
	auth := rpcFrame{Version: ProtocolVersion, Type: "auth", ClusterID: cfg.ClusterID, NodeID: hello.NodeID, ConnID: hello.ConnID, AccessKeyID: cfg.AccessKeyID, SecurityToken: cfg.SecurityToken, Sequence: 1}
	signFrame(cfg.SecretAccessKey, "client", &auth)
	if err := writeFrame(handshake, conn, cfg.MaxMessageBytes, auth); err != nil {
		return fail(err)
	}
	ready, err := readFrame(handshake, conn, cfg.MaxMessageBytes)
	if err != nil {
		return fail(err)
	}
	if ready.Type != "ready" || ready.Sequence != 1 || ready.ConnID != hello.ConnID || ready.NodeID != hello.NodeID || ready.ClusterID != cfg.ClusterID || !validFrame(cfg.SecretAccessKey, "server", ready) {
		return fail(Error(CodeUnauthenticated, "invalid RPC server proof"))
	}
	life, cancel := context.WithCancel(context.Background())
	client := &RPCClient{cfg: cfg, conn: conn, ctx: life, cancel: cancel, connID: hello.ConnID, nodeID: hello.NodeID, out: make(chan rpcOutbound, cfg.WriteQueue), slots: make(chan struct{}, cfg.MaxInflight), pending: make(map[string]chan rpcReply), closed: make(chan struct{})}
	client.wg.Add(2)
	go func() {
		defer client.wg.Done()
		runWriter(life, client.stop, conn, client.out, cfg.MaxMessageBytes, cfg.WriteTimeout, cfg.PingInterval, cfg.SecretAccessKey, "client", cfg.ClusterID, hello.NodeID, hello.ConnID, 1)
	}()
	go func() { defer client.wg.Done(); client.readLoop() }()
	go func() { client.wg.Wait(); close(client.closed) }()
	return client, nil
}

func (c *RPCClient) stop() { c.fail(Error(CodeUnavailable, "RPC connection closed")) }
func (c *RPCClient) fail(err error) {
	c.mu.Lock()
	if c.failure != nil {
		c.mu.Unlock()
		return
	}
	c.failure = err
	for id, ch := range c.pending {
		delete(c.pending, id)
		ch <- rpcReply{err: err}
	}
	c.mu.Unlock()
	c.cancel()
	_ = c.conn.CloseNow()
}
func (c *RPCClient) readLoop() {
	lastSeq := uint64(1)
	verifier := newFrameAuthenticator(c.cfg.SecretAccessKey, "server")
	reader := newRPCFrameReader()
	for {
		f, err := reader.read(c.ctx, c.conn, c.cfg.MaxMessageBytes)
		if err != nil {
			c.fail(fmt.Errorf("RPC transport: %w", err))
			return
		}
		if f.Type != "response" || f.ConnID != c.connID || f.ClusterID != c.cfg.ClusterID || f.NodeID != c.nodeID || f.Sequence <= lastSeq || !verifier.valid(f) {
			c.fail(Error(CodeUnauthenticated, "invalid RPC response"))
			return
		}
		lastSeq = f.Sequence
		c.mu.Lock()
		ch := c.pending[f.RequestID]
		delete(c.pending, f.RequestID)
		c.mu.Unlock()
		if ch != nil {
			reply := rpcReply{payload: f.Payload}
			if f.Error != nil {
				reply.err = f.Error
			}
			ch <- reply
		}
	}
}

func (c *RPCClient) Call(ctx context.Context, method string, args, result any) error {
	if method == "" || len(method) > 256 {
		return Error(CodeInvalidArgument, "RPC method must contain 1..256 bytes")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case c.slots <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-c.ctx.Done():
		return Error(CodeUnavailable, "RPC connection closed")
	}
	defer func() { <-c.slots }()
	// Admit before encoding: callers waiting on backpressure must not retain
	// an additional encoded message outside the bounded inflight budget.
	payload, err := json.Marshal(args)
	if err != nil {
		return err
	}
	id := strconv.FormatUint(c.next.Add(1), 10)
	ch := make(chan rpcReply, 1)
	c.mu.Lock()
	if c.failure != nil {
		err := c.failure
		c.mu.Unlock()
		return err
	}
	c.pending[id] = ch
	c.mu.Unlock()
	defer func() { c.mu.Lock(); delete(c.pending, id); c.mu.Unlock() }()
	f := rpcFrame{Type: "request", RequestID: id, Method: method, Payload: payload}
	if deadline, ok := ctx.Deadline(); ok {
		f.Deadline = deadline.UnixNano()
	}
	if !fitsFrameKnownPayload(c.cfg.MaxMessageBytes, f, c.cfg.ClusterID, c.nodeID, c.connID) {
		return Error(CodeResourceExhausted, "RPC request exceeds size limit")
	}
	select {
	case c.out <- rpcOutbound{frame: f, payloadValidated: true, sizeValidated: true}:
	case <-ctx.Done():
		return ctx.Err()
	case <-c.ctx.Done():
		return Error(CodeUnavailable, "RPC connection closed")
	}
	select {
	case reply := <-ch:
		if reply.err != nil {
			return reply.err
		}
		if result == nil {
			return nil
		}
		return json.Unmarshal(reply.payload, result)
	case <-ctx.Done():
		select {
		case c.out <- rpcOutbound{frame: rpcFrame{Type: "cancel", RequestID: id}}:
		default:
		}
		return ctx.Err()
	case <-c.ctx.Done():
		return Error(CodeUnavailable, "RPC connection closed")
	}
}

func (c *RPCClient) Close() error          { c.stop(); <-c.closed; return nil }
func (c *RPCClient) Done() <-chan struct{} { return c.closed }
