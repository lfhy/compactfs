// Package codecworker runs chunk codecs in an independently updatable process.
// The versioned HTTP protocol carries binary chunk bodies over a Unix socket.
package codecworker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/codec"
)

const ProtocolVersion = 1
const DefaultMaxChunkBytes int64 = 64 << 20

// BuildVersion may be set independently of the mount binary with -ldflags -X.
var BuildVersion = "dev"

type Info struct {
	Protocol      int                      `json:"protocol"`
	Version       string                   `json:"version"`
	PID           int                      `json:"pid"`
	Codecs        []string                 `json:"codecs"`
	MaxChunkBytes int64                    `json:"max_chunk_bytes"`
	Concurrency   int                      `json:"concurrency"`
	Prediction    *codec.PredictionOptions `json:"prediction,omitempty"`
	FileEncoding  bool                     `json:"file_encoding"`
	FileResults   bool                     `json:"file_results"`
	FileDecoding  bool                     `json:"file_decoding"`
}

type ServerOptions struct {
	Codecs        map[string]codec.Codec
	Concurrency   int
	MaxChunkBytes int64
	Timeout       time.Duration
	Predictor     *codec.Predictor
}

type Server struct {
	options   ServerOptions
	info      Info
	slots     chan struct{}
	buffers   sync.Pool
	fileMu    sync.Mutex
	fileConns map[net.Conn]context.CancelFunc
	fileWG    sync.WaitGroup
	closed    bool
}

func NewServer(options ServerOptions) (*Server, error) {
	if len(options.Codecs) == 0 {
		return nil, errors.New("worker requires at least one codec")
	}
	if options.Concurrency <= 0 {
		options.Concurrency = 4
	}
	if options.MaxChunkBytes == 0 {
		options.MaxChunkBytes = DefaultMaxChunkBytes
	}
	if options.MaxChunkBytes < 0 || options.MaxChunkBytes > 1<<30 {
		return nil, errors.New("worker max chunk bytes must be between 1 and 1 GiB")
	}
	if options.Timeout <= 0 {
		options.Timeout = 30 * time.Second
	}
	registered := make(map[string]codec.Codec, len(options.Codecs))
	info := Info{Protocol: ProtocolVersion, Version: BuildVersion, PID: os.Getpid(),
		MaxChunkBytes: options.MaxChunkBytes, Concurrency: options.Concurrency, FileEncoding: fileEncodingSupported, FileResults: fileEncodingSupported, FileDecoding: fileEncodingSupported}
	if options.Predictor != nil {
		prediction := options.Predictor.Options()
		info.Prediction = &prediction
	}
	for name, value := range options.Codecs {
		if name == "" || value == nil {
			return nil, errors.New("worker codec names and implementations must be nonempty")
		}
		registered[name] = value
		info.Codecs = append(info.Codecs, name)
	}
	options.Codecs = registered
	sort.Strings(info.Codecs)
	return &Server{options: options, info: info, slots: make(chan struct{}, options.Concurrency),
		buffers: sync.Pool{New: func() any { return new(bytes.Buffer) }}, fileConns: make(map[net.Conn]context.CancelFunc)}, nil
}

func wireLimit(raw int64) int64 { return raw + raw/8 + (1 << 20) }

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Compactfs-Protocol", strconv.Itoa(ProtocolVersion))
	w.Header().Set("X-Compactfs-Worker-Pid", strconv.Itoa(s.info.PID))
	w.Header().Set("X-Compactfs-Worker-Version", s.info.Version)
	if r.URL.Path == "/v1/info" && r.Method == http.MethodGet {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(s.info)
		return
	}
	if r.Method != http.MethodPost || (r.URL.Path != "/v1/encode" && r.URL.Path != "/v1/decode" && r.URL.Path != "/v1/encode-file" && r.URL.Path != "/v1/decode-file") {
		http.Error(w, "unsupported worker operation", http.StatusNotFound)
		return
	}
	value := s.options.Codecs[r.URL.Query().Get("codec")]
	if value == nil {
		http.Error(w, "unsupported codec", http.StatusBadRequest)
		return
	}
	if r.URL.Path == "/v1/encode-file" || r.URL.Path == "/v1/decode-file" {
		s.serveFile(w, r, value)
		return
	}
	limit := s.options.MaxChunkBytes
	if r.URL.Path == "/v1/decode" {
		limit = wireLimit(limit)
	}
	if r.ContentLength < 0 || r.ContentLength > limit {
		http.Error(w, "invalid chunk length", http.StatusRequestEntityTooLarge)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.options.Timeout)
	defer cancel()
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	case <-ctx.Done():
		http.Error(w, ctx.Err().Error(), http.StatusServiceUnavailable)
		return
	}
	// Acquire the concurrency slot before allocating a complete bounded chunk.
	input := make([]byte, int(r.ContentLength))
	if _, err := io.ReadFull(r.Body, input); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.serveChunk(w, r, ctx, value, input)
}

func (s *Server) serveChunk(w http.ResponseWriter, r *http.Request, ctx context.Context, value codec.Codec, input []byte) {
	buffer := s.buffers.Get().(*bytes.Buffer)
	buffer.Reset()
	defer func() { buffer.Reset(); s.buffers.Put(buffer) }()
	var err error
	if r.URL.Path != "/v1/decode" && r.URL.Path != "/v1/decode-file" {
		var stats codec.Stats
		var prediction codec.Prediction
		if s.options.Predictor != nil && r.URL.Query().Get("codec") != "raw" {
			var checkErr error
			prediction, checkErr = s.options.Predictor.Predict(ctx, input)
			if checkErr != nil {
				if ctx.Err() != nil {
					http.Error(w, ctx.Err().Error(), http.StatusRequestTimeout)
					return
				}
				prediction.Skip = false
				w.Header().Set("X-Compactfs-Check-Error", "1")
			}
			w.Header().Set("X-Compactfs-Check-Mode", s.options.Predictor.Options().Mode)
			w.Header().Set("X-Compactfs-Check-Bytes", strconv.FormatInt(prediction.SampleBytes, 10))
			w.Header().Set("X-Compactfs-Check-Nanos", strconv.FormatInt(prediction.Nanos, 10))
			w.Header().Set("X-Compactfs-Check-Ratio", strconv.FormatFloat(prediction.Ratio, 'g', -1, 64))
			w.Header().Set("X-Compactfs-Check-Entropy", strconv.FormatFloat(prediction.Entropy, 'g', -1, 64))
		}
		if prediction.Skip {
			// The mount already owns the raw bytes: bypass both the encoder and
			// its output buffer, and return only the raw representation marker.
			stats = codec.Stats{Name: "raw", RawSize: int64(len(input)), StoredSize: int64(len(input))}
			w.Header().Set("X-Compactfs-Check-Skipped", "1")
		} else {
			stats, err = value.Encode(ctx, input, limitedWriter{buffer, wireLimit(s.options.MaxChunkBytes)})
			if err == nil && strings.HasPrefix(r.URL.Query().Get("codec"), "fpga-") && !strings.HasPrefix(stats.Name, "fpga-") {
				w.Header().Set("X-Compactfs-Fallback", "cpu-"+stats.Name)
			}
			if err == nil {
				if stats.RawSize != int64(len(input)) || stats.StoredSize != int64(buffer.Len()) {
					err = errors.New("encoder returned inconsistent sizes")
				} else if buffer.Len() >= len(input) {
					stats.Name = "raw"
					stats.StoredSize = int64(len(input))
					buffer.Reset()
				}
			}
		}
		w.Header().Set("X-Compactfs-Codec", stats.Name)
		w.Header().Set("X-Compactfs-Raw-Size", strconv.FormatInt(stats.RawSize, 10))
		w.Header().Set("X-Compactfs-Stored-Size", strconv.FormatInt(stats.StoredSize, 10))
	} else {
		err = value.Decode(ctx, bytes.NewReader(input), limitedWriter{buffer, s.options.MaxChunkBytes})
		if err == nil && r.URL.Path == "/v1/decode-file" {
			expected, parseErr := strconv.ParseInt(r.Header.Get("X-Compactfs-Raw-Size"), 10, 64)
			if parseErr != nil || int64(buffer.Len()) != expected {
				err = errors.New("decoded file size mismatch")
			}
			w.Header().Set("X-Compactfs-Raw-Size", strconv.Itoa(buffer.Len()))
		}
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusUnprocessableEntity)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(buffer.Len()))
	_, _ = w.Write(buffer.Bytes())
}

type limitedWriter struct {
	buffer *bytes.Buffer
	limit  int64
}

func (w limitedWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > w.limit-int64(w.buffer.Len()) {
		return 0, errors.New("codec output exceeds worker chunk limit")
	}
	return w.buffer.Write(p)
}

// ListenUnix refuses to replace a live socket or a regular file. A socket left
// behind by a killed worker can be reclaimed by its replacement.
func ListenUnix(path string) (net.Listener, error) {
	if path == "" {
		return nil, errors.New("worker socket path is empty")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	if st, err := os.Lstat(path); err == nil {
		if st.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("worker socket path is not a socket: %s", path)
		}
		connection, dialErr := net.DialTimeout("unix", path, 100*time.Millisecond)
		if dialErr == nil {
			_ = connection.Close()
			return nil, fmt.Errorf("worker socket is already in use: %s", path)
		}
		if !errors.Is(dialErr, syscall.ECONNREFUSED) && !errors.Is(dialErr, os.ErrNotExist) {
			return nil, dialErr
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = listener.Close()
		return nil, err
	}
	return listener, nil
}
