//go:build !linux

package codecworker

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"

	"github.com/lfhy/compactfs/codec"
)

const fileEncodingSupported = false

func (s *Server) serveFile(w http.ResponseWriter, _ *http.Request, _ codec.Codec) {
	http.Error(w, "file encoding is unavailable", http.StatusNotImplemented)
}

func (r *remote) fileRequest(context.Context, *os.File, int64, *os.File) (*http.Response, func(), error) {
	return nil, nil, errors.New("file encoding is unavailable")
}

func fileInput(source *os.File, size int) ([]byte, func(), error) {
	data := make([]byte, size)
	_, err := source.ReadAt(data, 0)
	if errors.Is(err, io.EOF) && size == 0 {
		err = nil
	}
	return data, func() {}, err
}
