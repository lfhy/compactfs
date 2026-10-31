//go:build linux

package codecworker

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/lfhy/compactfs/codec"
	"golang.org/x/sys/unix"
)

const fileEncodingSupported = true

func fileInput(source *os.File, size int) ([]byte, func(), error) {
	if size == 0 {
		return nil, func() {}, nil
	}
	data, err := unix.Mmap(int(source.Fd()), 0, size, unix.PROT_READ, unix.MAP_PRIVATE)
	if err != nil {
		return nil, nil, err
	}
	return data, func() { _ = unix.Munmap(data) }, nil
}

func (r *remote) fileRequest(ctx context.Context, source *os.File, size int64, output *os.File) (_ *http.Response, _ func(), resultErr error) {
	return r.fileOperationRequest(ctx, source, size, output, "encode", 0)
}

func (r *remote) fileOperationRequest(ctx context.Context, source *os.File, size int64, output *os.File, operation string, rawSize int64) (_ *http.Response, _ func(), resultErr error) {
	connection, err := (&net.Dialer{}).DialContext(ctx, "unix", r.client.socket)
	if err != nil {
		return nil, nil, err
	}
	stop := context.AfterFunc(ctx, func() { _ = connection.Close() })
	closeRequest := func() { stop(); _ = connection.Close() }
	defer func() {
		if resultErr != nil {
			closeRequest()
		}
	}()
	if deadline, ok := ctx.Deadline(); ok {
		_ = connection.SetDeadline(deadline)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://compactfs-worker/v1/"+operation+"-file?codec="+url.QueryEscape(r.name), nil)
	if err != nil {
		return nil, nil, err
	}
	request.Header.Set("Connection", "Upgrade")
	protocol := fileProtocol
	version := byte(1)
	descriptors := []int{int(source.Fd())}
	if output != nil {
		protocol = fileResultProtocol
		version = 2
		descriptors = append(descriptors, int(output.Fd()))
	}
	request.Header.Set("Upgrade", protocol)
	request.Header.Set("X-Compactfs-Input-Size", strconv.FormatInt(size, 10))
	if operation == "decode" {
		request.Header.Set("X-Compactfs-Raw-Size", strconv.FormatInt(rawSize, 10))
	}
	if err := request.Write(connection); err != nil {
		return nil, nil, err
	}
	reader := bufio.NewReader(connection)
	response, err := http.ReadResponse(reader, request)
	if err != nil {
		return nil, nil, err
	}
	if response.StatusCode != http.StatusSwitchingProtocols {
		return response, closeRequest, nil
	}
	if response.Header.Get("Upgrade") != protocol {
		return nil, nil, errors.New("unsupported worker file protocol")
	}
	unixConnection, ok := connection.(*net.UnixConn)
	if !ok {
		return nil, nil, errors.New("file encoding requires a Unix connection")
	}
	rights := unix.UnixRights(descriptors...)
	n, oobn, err := unixConnection.WriteMsgUnix([]byte{version}, rights, nil)
	if err != nil {
		return nil, nil, err
	}
	if n != 1 || oobn != len(rights) {
		return nil, nil, io.ErrShortWrite
	}
	response, err = http.ReadResponse(reader, request)
	if err != nil {
		return nil, nil, err
	}
	return response, closeRequest, nil
}

func (s *Server) serveFile(w http.ResponseWriter, r *http.Request, value codec.Codec) {
	size, err := strconv.ParseInt(r.Header.Get("X-Compactfs-Input-Size"), 10, 64)
	protocol := r.Header.Get("Upgrade")
	withOutput := protocol == fileResultProtocol
	limit := s.options.MaxChunkBytes
	if r.URL.Path == "/v1/decode-file" {
		limit = wireLimit(limit)
		rawSize, parseErr := strconv.ParseInt(r.Header.Get("X-Compactfs-Raw-Size"), 10, 64)
		if parseErr != nil || rawSize < 0 || rawSize > s.options.MaxChunkBytes || !withOutput {
			http.Error(w, "invalid decoded output size or protocol", http.StatusBadRequest)
			return
		}
	}
	if err != nil || size < 0 || size > limit || r.ContentLength != 0 || (protocol != fileProtocol && !withOutput) {
		http.Error(w, "invalid file encoding request", http.StatusBadRequest)
		return
	}
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "file encoding needs a Unix HTTP connection", http.StatusBadRequest)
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
	connection, buffered, err := hijacker.Hijack()
	if err != nil {
		return
	}
	defer connection.Close()
	unixConnection, ok := connection.(*net.UnixConn)
	if !ok || buffered.Reader.Buffered() != 0 || !s.trackFile(connection, cancel) {
		return
	}
	defer s.untrackFile(connection)
	_ = connection.SetDeadline(time.Now().Add(s.options.Timeout))
	stop := context.AfterFunc(ctx, func() { _ = connection.Close() })
	defer stop()
	if _, err := fmt.Fprintf(connection, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: %s\r\n\r\n", protocol); err != nil {
		return
	}
	base := &fileResponseWriter{connection: connection, header: w.Header().Clone()}
	var writer http.ResponseWriter = base
	files, err := receiveFiles(unixConnection, withOutput)
	if err != nil {
		http.Error(writer, err.Error(), http.StatusBadRequest)
		return
	}
	source := files[0]
	defer source.Close()
	if withOutput {
		output := files[1]
		defer output.Close()
		inputInfo, inputErr := source.Stat()
		outputInfo, outputErr := output.Stat()
		if inputErr != nil || outputErr != nil || !outputInfo.Mode().IsRegular() || outputInfo.Size() != 0 || os.SameFile(inputInfo, outputInfo) {
			http.Error(base, "output must be a separate empty regular file", http.StatusBadRequest)
			return
		}
		writer = &fileOutputWriter{base: base, output: output, ctx: ctx}
	}
	// After the descriptor message the client sends no more input. Detect its
	// disconnect while encoding so cancellation also releases worker capacity.
	go func() {
		var next [1]byte
		_, _ = connection.Read(next[:])
		cancel()
	}()
	info, err := source.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() != size {
		http.Error(writer, "file must be a bounded immutable regular file of the declared size", http.StatusBadRequest)
		return
	}
	input, release, err := fileInput(source, int(size))
	if err != nil {
		http.Error(writer, err.Error(), http.StatusUnprocessableEntity)
		return
	}
	defer release()
	s.serveChunk(writer, r, ctx, value, input)
}

// receiveFile uses MSG_CMSG_CLOEXEC atomically, and closes every received FD on
// invalid/truncated messages. It accepts one read-only regular-file descriptor;
// the caller validates the size and owns the returned descriptor.
func receiveFile(connection *net.UnixConn) (*os.File, error) {
	files, err := receiveFiles(connection, false)
	if err != nil {
		return nil, err
	}
	return files[0], nil
}

func receiveFiles(connection *net.UnixConn, withOutput bool) (_ []*os.File, resultErr error) {
	control, err := connection.SyscallConn()
	if err != nil {
		return nil, err
	}
	data := make([]byte, 1)
	oob := make([]byte, unix.CmsgSpace(16*4))
	var n, oobn, flags int
	var receiveErr error
	err = control.Read(func(fd uintptr) bool {
		for {
			n, oobn, flags, _, receiveErr = unix.Recvmsg(int(fd), data, oob, unix.MSG_CMSG_CLOEXEC)
			if receiveErr == unix.EINTR {
				continue
			}
			return receiveErr != unix.EAGAIN && receiveErr != unix.EWOULDBLOCK
		}
	})
	if err != nil {
		return nil, err
	}
	if receiveErr != nil {
		return nil, receiveErr
	}
	messages, err := unix.ParseSocketControlMessage(oob[:oobn])
	if err != nil {
		return nil, err
	}
	var descriptors []int
	defer func() {
		if resultErr != nil {
			for _, fd := range descriptors {
				_ = unix.Close(fd)
			}
		}
	}()
	for _, message := range messages {
		if message.Header.Level == unix.SOL_SOCKET && message.Header.Type == unix.SCM_RIGHTS {
			fds, err := unix.ParseUnixRights(&message)
			if err != nil {
				return nil, err
			}
			descriptors = append(descriptors, fds...)
		}
	}
	count, version := 1, byte(1)
	if withOutput {
		count, version = 2, 2
	}
	if n != 1 || data[0] != version || flags&unix.MSG_CTRUNC != 0 || len(descriptors) != count {
		return nil, errors.New("file encoding descriptor count or protocol mismatch")
	}
	mode, err := unix.FcntlInt(uintptr(descriptors[0]), unix.F_GETFL, 0)
	if err != nil || mode&unix.O_ACCMODE != unix.O_RDONLY {
		return nil, errors.New("file encoding requires a read-only descriptor")
	}
	if withOutput {
		mode, err := unix.FcntlInt(uintptr(descriptors[1]), unix.F_GETFL, 0)
		if err != nil || mode&unix.O_ACCMODE != unix.O_RDWR || mode&unix.O_APPEND != 0 {
			return nil, errors.New("output requires a non-append read-write descriptor")
		}
	}
	files := make([]*os.File, len(descriptors))
	for i, fd := range descriptors {
		files[i] = os.NewFile(uintptr(fd), "compactfs-codec-file")
	}
	return files, nil
}

// Encoded bytes go to the shared private file. Only after closing the worker's
// writable descriptor do we acknowledge completion with an empty HTTP body.
type fileOutputWriter struct {
	base   *fileResponseWriter
	output *os.File
	ctx    context.Context
	status int
}

func (w *fileOutputWriter) Header() http.Header { return w.base.Header() }
func (w *fileOutputWriter) WriteHeader(status int) {
	w.status = status
	if status != http.StatusOK {
		w.base.WriteHeader(status)
	}
}
func (w *fileOutputWriter) Write(data []byte) (int, error) {
	if w.status != 0 && w.status != http.StatusOK {
		return w.base.Write(data)
	}
	err := w.ctx.Err()
	if err == nil {
		var n int
		n, err = w.output.WriteAt(data, 0)
		if err == nil && n != len(data) {
			err = io.ErrShortWrite
		}
	}
	closeErr := w.output.Close()
	if err == nil {
		err = closeErr
	}
	w.Header().Del("Content-Length")
	if err != nil {
		http.Error(w.base, err.Error(), http.StatusInternalServerError)
		return 0, err
	}
	w.Header().Set("Content-Length", "0")
	_, err = w.base.Write(nil)
	return len(data), err
}

type fileResponseWriter struct {
	connection net.Conn
	header     http.Header
	wrote      bool
	err        error
}

func (w *fileResponseWriter) Header() http.Header { return w.header }
func (w *fileResponseWriter) WriteHeader(status int) {
	if w.wrote {
		return
	}
	w.wrote = true
	writer := bufio.NewWriter(w.connection)
	_, w.err = fmt.Fprintf(writer, "HTTP/1.1 %d %s\r\n", status, http.StatusText(status))
	if w.err == nil {
		w.err = w.header.Write(writer)
	}
	if w.err == nil {
		_, w.err = writer.WriteString("Connection: close\r\n\r\n")
	}
	if w.err == nil {
		w.err = writer.Flush()
	}
}
func (w *fileResponseWriter) Write(data []byte) (int, error) {
	if !w.wrote {
		w.WriteHeader(http.StatusOK)
	}
	if w.err != nil {
		return 0, w.err
	}
	return w.connection.Write(data)
}
