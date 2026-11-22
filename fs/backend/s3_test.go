package backend

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/smithy-go"
)

type s3Request struct {
	method, key, condition, ifMatch, payloadHash string
	body                                         []byte
}

type s3TestServer struct {
	t                        *testing.T
	server                   *httptest.Server
	mu                       sync.Mutex
	objects                  map[string][]byte
	etags                    map[string]string
	omitPutETag              bool
	omitGetETag              bool
	ignorePutPrecondition    bool
	ignoreDeletePrecondition bool
	requests                 []s3Request
	fault                    func(http.ResponseWriter, *http.Request) bool // called with mu held
}

func newS3TestServer(t *testing.T, secure ...bool) *s3TestServer {
	t.Helper()
	f := &s3TestServer{t: t, objects: make(map[string][]byte), etags: make(map[string]string)}
	if len(secure) > 0 && secure[0] {
		f.server = httptest.NewTLSServer(http.HandlerFunc(f.serve))
	} else {
		f.server = httptest.NewServer(http.HandlerFunc(f.serve))
	}
	t.Cleanup(f.server.Close)
	return f
}

func (f *s3TestServer) backend(t *testing.T, prefix, tempDir string) *S3 {
	t.Helper()
	b, err := NewS3(context.Background(), S3Config{
		Bucket: "bucket", Region: "us-east-1", Endpoint: f.server.URL,
		Prefix: prefix, UsePathStyle: true, TempDir: tempDir,
		Credentials: credentials.NewStaticCredentialsProvider("test-key", "test-secret", "test-session"),
		HTTPClient:  f.server.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func s3TestError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_ = xml.NewEncoder(w).Encode(struct {
		XMLName xml.Name `xml:"Error"`
		Code    string
		Message string
	}{Code: code, Message: code})
}

func (f *s3TestServer) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !strings.Contains(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=test-key/") || r.Header.Get("X-Amz-Security-Token") != "test-session" {
		f.t.Error("S3 request was not signed with the configured credentials")
		s3TestError(w, 403, "AccessDenied")
		return
	}
	key := strings.TrimPrefix(r.URL.Path, "/bucket/")
	request := s3Request{method: r.Method, key: key, condition: r.Header.Get("If-None-Match"), ifMatch: r.Header.Get("If-Match"), payloadHash: r.Header.Get("X-Amz-Content-Sha256")}
	if r.Method == http.MethodPut {
		var err error
		request.body, err = io.ReadAll(r.Body)
		if err != nil {
			s3TestError(w, 400, "IncompleteBody")
			return
		}
		checksum := sha256.Sum256(request.body)
		if request.payloadHash != hex.EncodeToString(checksum[:]) && !(r.TLS != nil && request.payloadHash == "UNSIGNED-PAYLOAD") {
			f.t.Errorf("PUT did not sign the complete payload: %q", request.payloadHash)
		}
		md5sum := md5.Sum(request.body)
		if r.Header.Get("Content-MD5") != base64.StdEncoding.EncodeToString(md5sum[:]) {
			f.t.Error("PUT omitted or mismatched its server-checked content checksum")
			s3TestError(w, 400, "BadDigest")
			return
		}
	}
	f.requests = append(f.requests, request)
	if f.fault != nil && f.fault(w, r) {
		return
	}
	if r.URL.Path == "/bucket" && r.URL.Query().Get("list-type") == "2" {
		f.list(w, r)
		return
	}
	if !strings.HasPrefix(r.URL.Path, "/bucket/") {
		s3TestError(w, 404, "NoSuchBucket")
		return
	}
	data, exists := f.objects[key]
	switch r.Method {
	case http.MethodPut:
		if exists && request.condition == "*" && !f.ignorePutPrecondition {
			s3TestError(w, 412, "PreconditionFailed")
			return
		}
		md5sum := md5.Sum(request.body)
		f.objects[key] = request.body
		f.etags[key] = fmt.Sprintf(`"%x"`, md5sum)
		if !f.omitPutETag {
			w.Header().Set("ETag", f.etags[key])
		}
	case http.MethodGet, http.MethodHead:
		if !exists {
			s3TestError(w, 404, "NoSuchKey")
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.Header().Set("Last-Modified", time.Unix(1700000000, 0).UTC().Format(http.TimeFormat))
		if !f.omitGetETag {
			w.Header().Set("ETag", f.etag(key, data))
		}
		if r.Method == http.MethodGet {
			_, _ = w.Write(data)
		}
	case http.MethodDelete:
		if !exists {
			s3TestError(w, 404, "NoSuchKey")
			return
		}
		if request.ifMatch != "" && !f.ignoreDeletePrecondition && request.ifMatch != f.etag(key, data) {
			s3TestError(w, 412, "PreconditionFailed")
			return
		}
		delete(f.objects, key)
		delete(f.etags, key)
		w.WriteHeader(http.StatusNoContent)
	default:
		s3TestError(w, 405, "MethodNotAllowed")
	}
}

func (f *s3TestServer) etag(key string, data []byte) string {
	if etag := f.etags[key]; etag != "" {
		return etag
	}
	// Preloaded list fixtures have no PUT receipt.
	return `"opaque-etag"`
}

func (f *s3TestServer) list(w http.ResponseWriter, r *http.Request) {
	type item struct {
		Key          string
		Size         int64
		ETag         string
		LastModified string
	}
	page := struct {
		XMLName               xml.Name `xml:"ListBucketResult"`
		IsTruncated           bool
		NextContinuationToken string `xml:",omitempty"`
		Contents              []item
	}{}
	var keys []string
	for key := range f.objects {
		if strings.HasPrefix(key, r.URL.Query().Get("prefix")) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	start, _ := strconv.Atoi(r.URL.Query().Get("continuation-token"))
	end := min(start+2, len(keys)) // force pagination even for small test sets
	for _, key := range keys[start:end] {
		page.Contents = append(page.Contents, item{Key: key, Size: int64(len(f.objects[key])), ETag: f.etag(key, f.objects[key]), LastModified: "2023-11-14T22:13:20Z"})
	}
	if end < len(keys) {
		page.IsTruncated = true
		page.NextContinuationToken = strconv.Itoa(end)
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(page)
}

func TestS3ObjectsPaginationAndNamespaceIsolation(t *testing.T) {
	f := newS3TestServer(t)
	b := f.backend(t, "volumes/one/", t.TempDir())
	ctx := context.Background()
	for _, key := range []string{"chunks/aa", "chunks/ab", "chunks/ac", "chunks/b", "space +/中文"} {
		if err := b.Put(ctx, key, strings.NewReader("content"), 7); err != nil {
			t.Fatal(err)
		}
	}
	f.mu.Lock()
	f.objects["volumes/one-other/chunks/aa"] = []byte("outside")
	f.objects["volumes/one/chunks/a-folder/"] = nil
	f.mu.Unlock()
	objects, err := b.List(ctx, "chunks/a")
	var keys []string
	for _, object := range objects {
		keys = append(keys, object.Key)
		if object.Size != 7 || object.ETag == "" || object.ModTime.IsZero() {
			t.Errorf("listed metadata: %+v", object)
		}
	}
	if err != nil || !reflect.DeepEqual(keys, []string{"chunks/aa", "chunks/ab", "chunks/ac"}) {
		t.Fatalf("paginated prefix listing: %+v %v", objects, err)
	}
	info, err := b.Stat(ctx, "space +/中文")
	if err != nil || info.Key != "space +/中文" || info.Size != 7 || info.ETag == "" {
		t.Fatalf("object attributes: %+v %v", info, err)
	}
	r, err := b.Get(ctx, "space +/中文")
	if err != nil {
		t.Fatal(err)
	}
	data, readErr := io.ReadAll(r)
	closeErr := r.Close()
	if readErr != nil || closeErr != nil || string(data) != "content" {
		t.Fatalf("read object: %q %v %v", data, readErr, closeErr)
	}
	if err := b.Delete(ctx, "space +/中文"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Get(ctx, "space +/中文"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing GET: %v", err)
	}
	if _, err := b.Stat(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing HEAD: %v", err)
	}
	if err := b.Delete(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing DELETE: %v", err)
	}
}

func TestS3ImmutablePublicationAcrossClients(t *testing.T) {
	f := newS3TestServer(t)
	clients := []*S3{f.backend(t, "shared", ""), f.backend(t, "shared", "")}
	const writers = 12
	results := make(chan error, writers)
	var wg sync.WaitGroup
	for i := range writers {
		wg.Go(func() {
			data := bytes.Repeat([]byte{byte(i)}, 4096)
			results <- clients[i%2].PutImmutable(context.Background(), "same", bytes.NewReader(data), int64(len(data)))
		})
	}
	wg.Wait()
	close(results)
	success := 0
	for err := range results {
		if err == nil {
			success++
		} else if !errors.Is(err, ErrExists) {
			t.Fatal(err)
		}
	}
	if success != 1 {
		t.Fatalf("successful publications = %d", success)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, request := range f.requests {
		if request.method == http.MethodPut && request.condition != "*" {
			t.Fatal("immutable upload omitted its server-side precondition")
		}
	}
}

type s3FailingReader struct{ err error }

func (r s3FailingReader) Read(p []byte) (int, error) {
	return copy(p, "partial"), r.err
}

func TestS3SpoolingValidationAndCleanup(t *testing.T) {
	f := newS3TestServer(t)
	tempDir := t.TempDir()
	b := f.backend(t, "", tempDir)
	ctx := context.Background()
	// Hide seekability to exercise bounded disk spooling and unknown sizes.
	if err := b.Put(ctx, "stream", struct{ io.Reader }{strings.NewReader("streaming")}, -1); err != nil {
		t.Fatal(err)
	}
	failure := errors.New("input failure")
	for _, input := range []struct {
		name string
		r    io.Reader
		size int64
	}{
		{"short", strings.NewReader("short"), 6},
		{"long", strings.NewReader("long"), 3},
		{"stream-short", struct{ io.Reader }{strings.NewReader("short")}, 6},
		{"read-error", s3FailingReader{failure}, -1},
		{"too-large", strings.NewReader("small"), maxS3PutSize + 1},
	} {
		if err := b.Put(ctx, input.name, input.r, input.size); err == nil {
			t.Errorf("invalid %s upload reported success", input.name)
		} else if input.name == "read-error" && !errors.Is(err, failure) {
			t.Errorf("input failure lost: %v", err)
		}
	}
	files, err := os.ReadDir(tempDir)
	if err != nil || len(files) != 0 {
		t.Fatalf("upload temporary files leaked: %+v %v", files, err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.objects) != 1 || string(f.objects["stream"]) != "streaming" {
		t.Fatalf("invalid input published: %+v", f.objects)
	}
}

func TestS3SeekableOffsetAndInputOwnership(t *testing.T) {
	f := newS3TestServer(t)
	// A seekable input must not require a usable temporary directory.
	b := f.backend(t, "", t.TempDir()+"/absent")
	file, err := os.CreateTemp(t.TempDir(), "source")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if _, err := file.WriteString("skip-content"); err != nil {
		t.Fatal(err)
	}
	if _, err := file.Seek(5, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if err := b.Put(context.Background(), "key", file, 7); err != nil {
		t.Fatal(err)
	}
	if _, err := file.Stat(); err != nil {
		t.Fatalf("backend closed caller input: %v", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if string(f.objects["key"]) != "content" {
		t.Fatalf("seekable upload ignored initial offset: %q", f.objects["key"])
	}
}

func TestS3OwnerLeaseConditionalRelease(t *testing.T) {
	f := newS3TestServer(t)
	b := f.backend(t, "volumes/owner/", t.TempDir())
	ctx := context.Background()
	first, err := b.AcquireOwner(ctx, "locks/object")
	if err != nil {
		t.Fatal(err)
	}
	if !first.Valid() {
		t.Fatal("first acquisition returned an invalid lease")
	}
	if _, err := b.AcquireOwner(ctx, "locks/object"); !errors.Is(err, ErrExists) {
		t.Fatalf("occupied owner marker: %v", err)
	}
	if err := b.Delete(ctx, "locks/object"); err != nil {
		t.Fatal(err)
	}
	second, err := b.AcquireOwner(ctx, "locks/object")
	if err != nil {
		t.Fatal(err)
	}
	if err := b.ReleaseOwner(ctx, "locks/object", first); !errors.Is(err, ErrOwnerLost) {
		t.Fatalf("late release: %v", err)
	}
	if _, err := b.Stat(ctx, "locks/object"); err != nil {
		t.Fatalf("late release deleted the replacement: %v", err)
	}
	if err := b.ReleaseOwner(ctx, "locks/object", second); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Stat(ctx, "locks/object"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("released owner marker remains: %v", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	found := false
	for _, request := range f.requests {
		if request.method == http.MethodDelete && request.key == "volumes/owner/locks/object" && request.ifMatch != "" {
			if len(request.ifMatch) < 2 || request.ifMatch[0] != '"' || request.ifMatch[len(request.ifMatch)-1] != '"' {
				t.Fatalf("conditional owner release sent an unquoted If-Match: %q", request.ifMatch)
			}
			found = true
		}
	}
	if !found {
		t.Fatal("conditional owner release did not send If-Match")
	}
}

func TestS3OwnerAcquisitionFailsClosedWithoutETag(t *testing.T) {
	f := newS3TestServer(t)
	b := f.backend(t, "volumes/owner/", t.TempDir())
	f.mu.Lock()
	f.omitPutETag = true
	f.mu.Unlock()
	if _, err := b.AcquireOwner(context.Background(), "locks/no-etag"); err == nil {
		t.Fatal("owner acquisition without an ETag succeeded")
	}
	f.mu.Lock()
	f.omitPutETag = false
	f.mu.Unlock()
	if _, err := b.Stat(context.Background(), "locks/no-etag"); err != nil {
		t.Fatalf("failed acquisition removed its fail-closed marker: %v", err)
	}
}

func TestS3OwnerReleaseUsesHTTPPreconditionStatus(t *testing.T) {
	f := newS3TestServer(t)
	b := f.backend(t, "volumes/owner/", t.TempDir())
	ctx := context.Background()
	lease, err := b.AcquireOwner(ctx, "locks/status")
	if err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.fault = func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method != http.MethodDelete {
			return false
		}
		s3TestError(w, 412, "CompatibleServicePrecondition")
		return true
	}
	f.mu.Unlock()
	if err := b.ReleaseOwner(ctx, "locks/status", lease); !errors.Is(err, ErrOwnerLost) {
		t.Fatalf("nonstandard 412 did not map to ErrOwnerLost: %v", err)
	}
	if _, err := b.Stat(ctx, "locks/status"); err != nil {
		t.Fatalf("failed conditional release changed the marker: %v", err)
	}
}

func TestS3ImmutablePutUsesHTTPPreconditionStatus(t *testing.T) {
	f := newS3TestServer(t)
	b := f.backend(t, "", t.TempDir())
	if err := b.PutImmutable(context.Background(), "key", strings.NewReader("first"), 5); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.fault = func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method != http.MethodPut {
			return false
		}
		s3TestError(w, http.StatusPreconditionFailed, "CompatibleServicePrecondition")
		return true
	}
	f.mu.Unlock()
	err := b.PutImmutable(context.Background(), "key", strings.NewReader("second"), 6)
	if !errors.Is(err, ErrExists) {
		t.Fatalf("nonstandard immutable PUT 412 did not map to ErrExists: %v", err)
	}
	reader, err := b.Get(context.Background(), "key")
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	body, err := io.ReadAll(reader)
	if err != nil || string(body) != "first" {
		t.Fatalf("failed conditional PUT changed the object: body=%q err=%v", body, err)
	}
}

func TestS3OwnerInspectionAndConditionalCleanup(t *testing.T) {
	f := newS3TestServer(t)
	b := f.backend(t, "volumes/owner/", t.TempDir())
	ctx := context.Background()
	const key = "locks/crash-leftover"
	if _, err := b.AcquireOwner(ctx, key); err != nil {
		t.Fatal(err)
	}
	marker, err := b.InspectOwner(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if !marker.Valid() || marker.Size() != 32 {
		t.Fatalf("inspected marker: %+v", marker)
	}
	changed := marker
	changed.fingerprint = strings.Repeat("0", 64)
	if err := b.RemoveOwnerIfUnchanged(ctx, key, changed); !errors.Is(err, ErrOwnerChanged) {
		t.Fatalf("changed fingerprint cleanup: %v", err)
	}
	if _, err := b.Stat(ctx, key); err != nil {
		t.Fatalf("rejected cleanup deleted the marker: %v", err)
	}
	if err := b.RemoveOwnerIfUnchanged(ctx, key, marker); err != nil {
		t.Fatal(err)
	}
	if _, err := b.InspectOwner(ctx, key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cleaned marker remains: %v", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	sawGET, sawConditionalDelete := false, false
	for _, request := range f.requests {
		if request.key != "volumes/owner/"+key {
			continue
		}
		if request.method == http.MethodGet {
			sawGET = true
		}
		if request.method == http.MethodDelete && request.ifMatch != "" {
			sawConditionalDelete = true
		}
	}
	if !sawGET || !sawConditionalDelete {
		t.Fatalf("cleanup did not use GET plus conditional DELETE: get=%v delete=%v", sawGET, sawConditionalDelete)
	}
}

func TestS3OwnerCleanupProbeRequiresEnforcedPreconditions(t *testing.T) {
	t.Run("enforced", func(t *testing.T) {
		f := newS3TestServer(t)
		b := f.backend(t, "base", t.TempDir())
		if err := (Prefix{Base: b, Prefix: "tenant"}).ProbeOwnerCleanup(context.Background(), "probes/owner"); err != nil {
			t.Fatal(err)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		for key := range f.objects {
			if strings.HasPrefix(key, "base/tenant/probes/owner/") {
				t.Fatalf("probe left a temporary object: %s", key)
			}
		}
		sawConditionalDelete := false
		for _, request := range f.requests {
			if request.method == http.MethodDelete && request.ifMatch != "" && strings.HasPrefix(request.key, "base/tenant/probes/owner/") {
				sawConditionalDelete = true
			}
		}
		if !sawConditionalDelete {
			t.Fatal("probe did not exercise a conditional delete in the prefixed namespace")
		}
	})

	t.Run("ignored delete precondition", func(t *testing.T) {
		f := newS3TestServer(t)
		b := f.backend(t, "", t.TempDir())
		f.mu.Lock()
		f.ignoreDeletePrecondition = true
		f.mu.Unlock()
		err := b.ProbeOwnerCleanup(context.Background(), "probes/owner")
		if !errors.Is(err, ErrOwnerConditionUnsupported) {
			t.Fatalf("ignored delete precondition: %v", err)
		}
		f.mu.Lock()
		objects := len(f.objects)
		f.mu.Unlock()
		if objects != 0 {
			t.Fatalf("unsafe provider retained %d probe objects", objects)
		}
	})

	t.Run("ignored create precondition", func(t *testing.T) {
		f := newS3TestServer(t)
		b := f.backend(t, "", t.TempDir())
		f.mu.Lock()
		f.ignorePutPrecondition = true
		f.mu.Unlock()
		err := b.ProbeOwnerCleanup(context.Background(), "probes/owner")
		if !errors.Is(err, ErrOwnerConditionUnsupported) {
			t.Fatalf("ignored create precondition: %v", err)
		}
		f.mu.Lock()
		objects := len(f.objects)
		f.mu.Unlock()
		if objects != 0 {
			t.Fatalf("conditional cleanup retained %d probe objects", objects)
		}
	})
}

func TestS3OwnerCleanupPreservesReplacementAndFailsClosedWithoutETag(t *testing.T) {
	f := newS3TestServer(t)
	b := f.backend(t, "", t.TempDir())
	ctx := context.Background()
	const key = "locks/replaced"
	first, err := b.AcquireOwner(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	firstMarker, err := b.InspectOwner(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	second, err := b.AcquireOwner(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.RemoveOwnerIfUnchanged(ctx, key, firstMarker); !errors.Is(err, ErrOwnerChanged) {
		t.Fatalf("stale S3 cleanup: %v", err)
	}
	if _, err := b.Stat(ctx, key); err != nil {
		t.Fatalf("stale S3 cleanup deleted the replacement: %v", err)
	}
	if err := b.ReleaseOwner(ctx, key, first); !errors.Is(err, ErrOwnerLost) {
		t.Fatalf("old S3 release: %v", err)
	}
	if err := b.ReleaseOwner(ctx, key, second); err != nil {
		t.Fatal(err)
	}

	if _, err := b.AcquireOwner(ctx, key); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.omitGetETag = true
	f.mu.Unlock()
	if _, err := b.InspectOwner(ctx, key); err == nil {
		t.Fatal("owner inspection without a GET ETag succeeded")
	}
	f.mu.Lock()
	f.omitGetETag = false
	f.mu.Unlock()
	if _, err := b.Stat(ctx, key); err != nil {
		t.Fatalf("failed S3 inspection changed the marker: %v", err)
	}
	current, err := b.InspectOwner(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.fault = func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method != http.MethodDelete {
			return false
		}
		s3TestError(w, http.StatusPreconditionFailed, "CompatibleServicePrecondition")
		return true
	}
	f.mu.Unlock()
	if err := b.RemoveOwnerIfUnchanged(ctx, key, current); !errors.Is(err, ErrOwnerChanged) {
		t.Fatalf("cleanup precondition failure: %v", err)
	}
	if _, err := b.Stat(ctx, key); err != nil {
		t.Fatalf("failed S3 conditional cleanup changed the marker: %v", err)
	}
}

func TestS3PreservesServiceErrorsAndConditionalFailures(t *testing.T) {
	for _, test := range []struct {
		status int
		code   string
	}{
		{403, "AccessDenied"}, {404, "NoSuchBucket"},
		{409, "ConditionalRequestConflict"}, {501, "NotImplemented"},
	} {
		t.Run(test.code, func(t *testing.T) {
			f := newS3TestServer(t)
			b := f.backend(t, "", t.TempDir())
			f.fault = func(w http.ResponseWriter, _ *http.Request) bool {
				s3TestError(w, test.status, test.code)
				return true
			}
			err := b.PutImmutable(context.Background(), "key", strings.NewReader("content"), 7)
			var api smithy.APIError
			if !errors.As(err, &api) || api.ErrorCode() != test.code || errors.Is(err, ErrNotFound) || errors.Is(err, ErrNotSupported) || errors.Is(err, ErrExists) {
				t.Fatalf("service error was hidden or caused unsafe fallback: %v", err)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			for _, request := range f.requests {
				if request.method == http.MethodPut && request.condition != "*" {
					t.Fatal("failed conditional publication retried unconditionally")
				}
			}
		})
	}
}

func TestS3CancellationAndBrokenPagination(t *testing.T) {
	f := newS3TestServer(t)
	b := f.backend(t, "", t.TempDir())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := b.Put(ctx, "key", strings.NewReader("x"), 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("upload cancellation lost: %v", err)
	}
	if _, err := b.Get(ctx, "key"); !errors.Is(err, context.Canceled) {
		t.Fatalf("download cancellation lost: %v", err)
	}
	f.fault = func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Query().Get("list-type") == "2" {
			_, _ = fmt.Fprint(w, "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>same</NextContinuationToken></ListBucketResult>")
			return true
		}
		return false
	}
	if _, err := b.List(context.Background(), ""); err == nil {
		t.Fatal("repeated continuation token returned a successful incomplete listing")
	}
}

func TestS3RetryReplaysSpoolAndCleansItAfterCompletion(t *testing.T) {
	t.Setenv("AWS_MAX_ATTEMPTS", "2")
	f := newS3TestServer(t, true)
	tempDir := t.TempDir()
	b := f.backend(t, "", tempDir)
	attempts := 0
	f.fault = func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodPut {
			attempts++
			files, err := os.ReadDir(tempDir)
			if err != nil || len(files) != 1 {
				t.Errorf("upload spool released before request completion: %v %v", files, err)
			}
			if attempts == 1 {
				s3TestError(w, 503, "SlowDown")
				return true
			}
		}
		return false
	}
	if err := b.PutImmutable(context.Background(), "key", struct{ io.Reader }{strings.NewReader("retry payload")}, 13); err != nil {
		t.Fatal(err)
	}
	files, err := os.ReadDir(tempDir)
	if err != nil || len(files) != 0 {
		t.Fatalf("spool survived completed upload: %+v %v", files, err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if attempts != 2 || len(f.requests) != 2 || !bytes.Equal(f.requests[0].body, f.requests[1].body) || string(f.objects["key"]) != "retry payload" {
		t.Fatalf("upload did not replay the complete body: attempts=%d", attempts)
	}
}

func TestS3CancelsInFlightRequest(t *testing.T) {
	f := newS3TestServer(t)
	b := f.backend(t, "", t.TempDir())
	started := make(chan struct{})
	f.fault = func(_ http.ResponseWriter, r *http.Request) bool {
		close(started)
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
			t.Error("cancelled request remained active")
		}
		return true
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := b.Get(ctx, "key")
		result <- err
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("request never started")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("in-flight cancellation lost: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("request did not return after cancellation")
	}
}

func TestS3StaticCredentialsAndURIOverrideEnvironment(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "other-environment-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "other-environment-secret")
	t.Setenv("AWS_SESSION_TOKEN", "other-environment-token")
	f := newS3TestServer(t)
	b, err := NewS3(context.Background(), S3Config{
		URL: "s3://bucket/tenant%20one/", Region: "us-east-1", Endpoint: f.server.URL,
		AddressingStyle: "path", AccessKeyID: "test-key", SecretAccessKey: "test-secret", SessionToken: "test-session",
	})
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := b.client.Options().Credentials.Retrieve(context.Background())
	if err != nil || resolved.AccessKeyID != "test-key" || resolved.SecretAccessKey != "test-secret" || resolved.SessionToken != "test-session" {
		t.Fatalf("explicit credential selection failed: %v", err)
	}
	if err := b.PutImmutable(context.Background(), "space +/中文", strings.NewReader("content"), 7); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if string(f.objects["tenant one/space +/中文"]) != "content" {
		t.Fatal("S3 URI prefix or object path was escaped more than once")
	}
}

type s3HTTPClientFunc func(*http.Request) (*http.Response, error)

func (f s3HTTPClientFunc) Do(r *http.Request) (*http.Response, error) { return f(r) }

func TestS3AddressingFormats(t *testing.T) {
	for _, style := range []string{"auto", "path", "virtual"} {
		t.Run(style, func(t *testing.T) {
			client := s3HTTPClientFunc(func(r *http.Request) (*http.Response, error) {
				wantHost, wantPath := "bucket.objects.example.com", "/tenant%20one/space%20%2B/%E4%B8%AD%E6%96%87"
				if style == "path" {
					wantHost, wantPath = "objects.example.com", "/bucket"+wantPath
				}
				if r.URL.Host != wantHost || r.URL.EscapedPath() != wantPath {
					t.Errorf("addressing %s: host=%q path=%q", style, r.URL.Host, r.URL.EscapedPath())
				}
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("content")), Request: r}, nil
			})
			b, err := NewS3(context.Background(), S3Config{
				URL: "s3://bucket/tenant%20one", Region: "us-east-1", Endpoint: "https://objects.example.com",
				AddressingStyle: style, AccessKeyID: "test-key", SecretAccessKey: "test-secret", HTTPClient: client,
			})
			if err != nil {
				t.Fatal(err)
			}
			r, err := b.Get(context.Background(), "space +/中文")
			if err != nil {
				t.Fatal(err)
			}
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestS3InvalidOptionsDoNotExposeCredentials(t *testing.T) {
	for name, change := range map[string]func(*S3Config){
		"missing-sk":  func(c *S3Config) { c.AccessKeyID = "private-test-ak" },
		"missing-ak":  func(c *S3Config) { c.SecretAccessKey = "private-test-sk" },
		"token-alone": func(c *S3Config) { c.SessionToken = "private-test-token" },
		"two-providers": func(c *S3Config) {
			c.AccessKeyID, c.SecretAccessKey, c.Credentials = "private-test-ak", "private-test-sk", aws.AnonymousCredentials{}
		},
		"wrong-uri":       func(c *S3Config) { c.URL = "https://bucket/prefix" },
		"uri-credentials": func(c *S3Config) { c.URL = "s3://private-test-ak:private-test-sk@bucket/prefix" },
		"uri-conflict":    func(c *S3Config) { c.URL = "s3://other-bucket/prefix" },
		"uri-query":       func(c *S3Config) { c.URL = "s3://bucket/prefix?token=private-test-token" },
		"uri-traversal":   func(c *S3Config) { c.URL = "s3://bucket/../../outside" },
		"style-conflict":  func(c *S3Config) { c.AddressingStyle, c.UsePathStyle = "virtual", true },
		"style-invalid":   func(c *S3Config) { c.AddressingStyle = "unknown" },
		"virtual-ip":      func(c *S3Config) { c.AddressingStyle, c.Endpoint = "virtual", "https://127.0.0.1" },
		"virtual-bucket":  func(c *S3Config) { c.AddressingStyle, c.Bucket = "virtual", "invalid_bucket" },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := S3Config{Bucket: "bucket"}
			change(&cfg)
			_, err := NewS3(context.Background(), cfg)
			if err == nil {
				t.Fatal("invalid S3 configuration accepted")
			}
			for _, secret := range []string{"private-test-ak", "private-test-sk", "private-test-token"} {
				if strings.Contains(err.Error(), secret) {
					t.Fatal("configuration error exposed a credential value")
				}
			}
		})
	}
}
