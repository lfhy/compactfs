package backend

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// Single-request uploads keep conditional publication atomic. Compactfs chunks
// are normally much smaller; multipart upload is not used by this backend.
const maxS3PutSize int64 = 5 << 30

// S3Config selects an existing bucket in AWS S3 or a compatible object store.
// Empty Region uses the SDK configuration, then us-east-1. Without explicit
// credentials, the SDK uses its environment/shared-file/workload-identity chain.
type S3Config struct {
	// URL optionally supplies bucket and prefix as s3://bucket/prefix. Explicit
	// Bucket/Prefix values must agree with the URL when both are supplied.
	URL          string `toml:"url,omitempty" mapstructure:"url"`
	Bucket       string `toml:"bucket,omitempty" mapstructure:"bucket"`
	Region       string `toml:"region,omitempty" mapstructure:"region"`
	Endpoint     string `toml:"endpoint,omitempty" mapstructure:"endpoint"`
	Prefix       string `toml:"prefix,omitempty" mapstructure:"prefix"`
	UsePathStyle bool   `toml:"path_style,omitempty" mapstructure:"path_style"`
	// AddressingStyle is auto (default), path or virtual. UsePathStyle remains
	// supported for callers using the earlier boolean option.
	AddressingStyle string `toml:"addressing_style,omitempty" mapstructure:"addressing_style"`
	// AccessKeyID and SecretAccessKey must be provided together. SessionToken is
	// optional. Static credentials and a Credentials provider are mutually exclusive.
	AccessKeyID     string `toml:"access_key_id,omitempty" mapstructure:"access_key_id"`
	SecretAccessKey string `toml:"secret_access_key,omitempty" mapstructure:"secret_access_key"`
	SessionToken    string `toml:"session_token,omitempty" mapstructure:"session_token"`
	// TempDir holds temporary uploads for non-seekable readers. Empty uses the
	// system temporary directory. The files are closed and removed before return.
	TempDir     string                  `toml:"temp_dir,omitempty" mapstructure:"temp_dir"`
	Credentials aws.CredentialsProvider `toml:"-" mapstructure:"-"`
	HTTPClient  aws.HTTPClient          `toml:"-" mapstructure:"-"`
}

// S3 stores objects with signed streaming requests. It owns no bucket or caller
// resources and performs no bucket creation. Conditional writes must be supported
// by the endpoint; PutImmutable never falls back to an unconditional write.
type S3 struct {
	client  *s3.Client
	bucket  string
	prefix  string
	tempDir string
}

func NewS3(ctx context.Context, cfg S3Config) (*S3, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var err error
	cfg, err = cfg.normalized()
	if err != nil {
		return nil, err
	}
	var options []func(*awsconfig.LoadOptions) error
	if cfg.Region != "" {
		options = append(options, awsconfig.WithRegion(cfg.Region))
	}
	if cfg.Credentials != nil {
		options = append(options, awsconfig.WithCredentialsProvider(cfg.Credentials))
	} else if cfg.AccessKeyID != "" {
		options = append(options, awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(cfg.AccessKeyID, cfg.SecretAccessKey, cfg.SessionToken)))
	}
	if cfg.HTTPClient != nil {
		options = append(options, awsconfig.WithHTTPClient(cfg.HTTPClient))
	}
	loaded, err := awsconfig.LoadDefaultConfig(ctx, options...)
	if err != nil {
		return nil, fmt.Errorf("load s3 configuration: %w", err)
	}
	if loaded.Region == "" {
		loaded.Region = "us-east-1"
	}
	client := s3.NewFromConfig(loaded, func(options *s3.Options) {
		options.UsePathStyle = cfg.UsePathStyle
		if cfg.Endpoint != "" {
			options.BaseEndpoint = aws.String(cfg.Endpoint)
		}
		// Send an explicit Content-MD5 below instead of optional aws-chunked
		// checksum trailers, which some compatible endpoints do not implement.
		options.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
	})
	prefix := cfg.Prefix
	if prefix != "" {
		prefix += "/"
	}
	return &S3{client: client, bucket: cfg.Bucket, prefix: prefix, tempDir: cfg.TempDir}, nil
}

// Validate checks credentials, locations and addressing without loading AWS
// configuration or making requests. Errors never include credential values.
func (cfg S3Config) Validate() error {
	_, err := cfg.normalized()
	return err
}

func (cfg S3Config) normalized() (S3Config, error) {
	if cfg.URL != "" {
		location, err := url.Parse(cfg.URL)
		if err != nil || location.Scheme != "s3" || location.Host == "" || location.User != nil || location.RawQuery != "" || location.ForceQuery || location.Fragment != "" || location.Opaque != "" {
			return cfg, errors.New("s3 URL must be s3://bucket/prefix without credentials, query or fragment")
		}
		prefix := strings.TrimSuffix(strings.TrimPrefix(location.Path, "/"), "/")
		if cfg.Bucket != "" && cfg.Bucket != location.Host || cfg.Prefix != "" && strings.TrimSuffix(cfg.Prefix, "/") != prefix {
			return cfg, errors.New("s3 URL conflicts with explicit bucket or prefix")
		}
		cfg.Bucket, cfg.Prefix = location.Host, prefix
	}
	if cfg.Bucket == "" || strings.ContainsAny(cfg.Bucket, "/\\\x00 \t\r\n:@%") {
		return cfg, errors.New("s3 backend requires a bucket name without a scheme, port or path")
	}
	if cfg.Prefix != "" {
		var err error
		cfg.Prefix, err = cleanKey(strings.TrimSuffix(cfg.Prefix, "/"))
		if err != nil {
			return cfg, errors.New("s3 prefix must be a relative slash path inside the bucket")
		}
	}
	var endpoint *url.URL
	if cfg.Endpoint != "" {
		var err error
		endpoint, err = url.Parse(cfg.Endpoint)
		if err != nil || (endpoint.Scheme != "http" && endpoint.Scheme != "https") || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.ForceQuery || endpoint.Fragment != "" {
			return cfg, errors.New("s3 endpoint must be an http(s) URL without credentials, query or fragment")
		}
	}
	static := cfg.AccessKeyID != "" || cfg.SecretAccessKey != "" || cfg.SessionToken != ""
	if static && (strings.TrimSpace(cfg.AccessKeyID) == "" || strings.TrimSpace(cfg.SecretAccessKey) == "") {
		return cfg, errors.New("s3 access_key_id and secret_access_key must be supplied together; session_token is optional")
	}
	if static && cfg.Credentials != nil {
		return cfg, errors.New("s3 static credentials cannot be combined with a Credentials provider")
	}
	cfg.AddressingStyle = strings.ToLower(strings.TrimSpace(cfg.AddressingStyle))
	switch cfg.AddressingStyle {
	case "", "auto":
	case "path":
		cfg.UsePathStyle = true
	case "virtual":
		if cfg.UsePathStyle {
			return cfg, errors.New("s3 virtual addressing conflicts with path_style=true")
		}
		// Otherwise the SDK may silently choose path addressing for a bucket
		// or endpoint which cannot be represented by a virtual hostname.
		if !s3VirtualBucket(cfg.Bucket) || endpoint != nil && net.ParseIP(endpoint.Hostname()) != nil {
			return cfg, errors.New("s3 virtual addressing requires a DNS bucket name and DNS endpoint; use auto or path for other names")
		}
		if strings.Contains(cfg.Bucket, ".") && (endpoint == nil || endpoint.Scheme == "https") {
			return cfg, errors.New("s3 virtual addressing over TLS requires a bucket without dots; use auto or path")
		}
	default:
		return cfg, errors.New("s3 addressing_style must be auto, path or virtual")
	}
	return cfg, nil
}

func s3VirtualBucket(bucket string) bool {
	if len(bucket) < 3 || len(bucket) > 63 || net.ParseIP(bucket) != nil {
		return false
	}
	for _, label := range strings.Split(bucket, ".") {
		if label == "" || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, c := range label {
			if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
				return false
			}
		}
	}
	return true
}

func (b *S3) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	return b.put(ctx, key, r, size, false)
}

func (b *S3) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	return b.put(ctx, key, r, size, true)
}

func (b *S3) put(ctx context.Context, key string, r io.Reader, size int64, immutable bool) error {
	_, err := b.putObject(ctx, key, r, size, immutable)
	return err
}

func (b *S3) putObject(ctx context.Context, key string, r io.Reader, size int64, immutable bool) (*s3.PutObjectOutput, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	objectKey, err := b.key(key)
	if err != nil {
		return nil, err
	}
	body, length, cleanup, err := b.prepareBody(ctx, r, size)
	if err != nil {
		return nil, err
	}
	defer cleanup()
	checksum, err := s3BodyChecksum(ctx, body, length)
	if err != nil {
		return nil, err
	}
	input := &s3.PutObjectInput{
		Bucket: aws.String(b.bucket), Key: aws.String(objectKey),
		Body:          &contextReadSeeker{contextReader: contextReader{ctx: ctx, reader: body}, seeker: body},
		ContentLength: aws.Int64(length),
		ContentMD5:    aws.String(checksum),
	}
	if immutable {
		input.IfNoneMatch = aws.String("*")
	}
	output, err := b.client.PutObject(ctx, input)
	if immutable {
		var api smithy.APIError
		preconditionCode := errors.As(err, &api) && api.ErrorCode() == "PreconditionFailed"
		if preconditionCode || s3HTTPStatus(err) == http.StatusPreconditionFailed {
			return nil, fmt.Errorf("%w: %w", ErrExists, err)
		}
	}
	if err != nil {
		return nil, s3Error(err)
	}
	return output, nil
}

// AcquireOwner publishes a unique marker with If-None-Match and binds the
// returned lease to the ETag from the same PutObject response.
func (b *S3) AcquireOwner(ctx context.Context, key string) (OwnerLease, error) {
	token, err := newOwnerToken()
	if err != nil {
		return OwnerLease{}, err
	}
	marker, err := ownerBytes(token)
	if err != nil {
		return OwnerLease{}, err
	}
	output, err := b.putObject(ctx, key, bytes.NewReader(marker), int64(len(marker)), true)
	if err != nil {
		return OwnerLease{}, err
	}
	if output == nil {
		return OwnerLease{}, errors.New("s3 conditional owner publication returned no response")
	}
	etag, err := s3ETagCondition(aws.ToString(output.ETag))
	if err != nil {
		// A published marker without its acquisition receipt is fail-closed;
		// unconditionally deleting it could remove a concurrent replacement.
		return OwnerLease{}, fmt.Errorf("s3 conditional owner publication did not return a usable ETag: %w", err)
	}
	return OwnerLease{value: etag}, nil
}

// ReleaseOwner uses S3's conditional DELETE. The service requires
// s3:DeleteObject and s3:GetObject for an ETag If-Match precondition.
func (b *S3) ReleaseOwner(ctx context.Context, key string, lease OwnerLease) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if lease.value == "" {
		return ErrOwnerLost
	}
	ifMatch, err := s3ETagCondition(lease.value)
	if err != nil {
		return fmt.Errorf("%w: invalid S3 owner ETag: %v", ErrOwnerLost, err)
	}
	objectKey, err := b.key(key)
	if err != nil {
		return err
	}
	_, err = b.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(b.bucket), Key: aws.String(objectKey), IfMatch: aws.String(ifMatch),
	})
	if err != nil {
		var api smithy.APIError
		code := ""
		if errors.As(err, &api) {
			code = api.ErrorCode()
		}
		switch {
		case code == "PreconditionFailed" || s3HTTPStatus(err) == http.StatusPreconditionFailed:
			return fmt.Errorf("%w: %w", ErrOwnerLost, err)
		case code == "NoSuchKey" || code == "NotFound" || s3HTTPStatus(err) == http.StatusNotFound:
			return fmt.Errorf("%w: %w", ErrNotFound, err)
		}
		return s3Error(err)
	}
	return nil
}

// InspectOwner reads the marker body and requires an ETag from the same GET so
// later cleanup can use a server-side conditional delete. Missing ETags fail
// closed rather than exposing a fingerprint that cannot be enforced.
func (b *S3) InspectOwner(ctx context.Context, key string) (OwnerMarker, error) {
	owner, _, err := b.inspectOwnerObject(ctx, key)
	return owner, err
}

// RemoveOwnerIfUnchanged re-reads the marker, checks its full body digest, and
// deletes that exact S3 generation with DeleteObject.IfMatch. A replacement
// marker is preserved when the service rejects the stale ETag.
func (b *S3) RemoveOwnerIfUnchanged(ctx context.Context, key string, observed OwnerMarker) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	objectKey, err := b.key(key)
	if err != nil {
		return err
	}
	if !observed.Valid() || observed.key != objectKey {
		return ErrOwnerChanged
	}
	owner, etag, err := b.inspectOwnerObject(ctx, key)
	if err != nil {
		return err
	}
	if owner.Fingerprint() != observed.Fingerprint() || owner.condition != observed.condition {
		return ErrOwnerChanged
	}
	return b.deleteOwnerIfMatch(ctx, objectKey, etag)
}

func (b *S3) deleteOwnerIfMatch(ctx context.Context, objectKey, etag string) error {
	ifMatch, err := s3ETagCondition(etag)
	if err != nil {
		return ErrOwnerChanged
	}
	_, err = b.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(b.bucket), Key: aws.String(objectKey), IfMatch: aws.String(ifMatch),
	})
	if err != nil {
		var api smithy.APIError
		code := ""
		if errors.As(err, &api) {
			code = api.ErrorCode()
		}
		switch {
		case code == "PreconditionFailed" || s3HTTPStatus(err) == http.StatusPreconditionFailed:
			return fmt.Errorf("%w: %w", ErrOwnerChanged, err)
		case code == "NoSuchKey" || code == "NotFound" || s3HTTPStatus(err) == http.StatusNotFound:
			return fmt.Errorf("%w: %w", ErrNotFound, err)
		}
		return s3Error(err)
	}
	return nil
}

// ProbeOwnerCleanup verifies the exact S3 preconditions used by owner markers
// against a uniquely named temporary object. A provider which accepts a stale
// If-Match, silently ignores If-None-Match, or reports a missing marker keeps
// this method from succeeding. Probe objects are removed through the same
// conditional path; failures retain a unique diagnostic key instead of
// deleting an unknown object.
func (b *S3) ProbeOwnerCleanup(ctx context.Context, namespace string) (retErr error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	cleanNamespace, err := cleanKey(strings.TrimSuffix(namespace, "/"))
	if err != nil {
		return fmt.Errorf("invalid owner cleanup probe namespace: %w", err)
	}
	var probeKey string
	var lease OwnerLease
	for attempt := 0; attempt < 4; attempt++ {
		token, err := newOwnerToken()
		if err != nil {
			return err
		}
		probeKey = cleanNamespace + "/" + token
		lease, err = b.AcquireOwner(ctx, probeKey)
		if errors.Is(err, ErrExists) {
			continue
		}
		if err != nil {
			return fmt.Errorf("probe conditional create: %w", err)
		}
		break
	}
	if !lease.Valid() {
		return errors.New("owner cleanup probe could not allocate a unique marker")
	}
	cleanup := true
	defer func() {
		if !cleanup {
			return
		}
		marker, inspectErr := b.InspectOwner(ctx, probeKey)
		if errors.Is(inspectErr, ErrNotFound) {
			return
		}
		if inspectErr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("clean probe marker after failure: inspect: %w", inspectErr))
			return
		}
		if removeErr := b.RemoveOwnerIfUnchanged(ctx, probeKey, marker); removeErr != nil && !errors.Is(removeErr, ErrNotFound) {
			retErr = errors.Join(retErr, fmt.Errorf("clean probe marker after failure: %w", removeErr))
		}
	}()

	if _, err := b.AcquireOwner(ctx, probeKey); err == nil {
		return fmt.Errorf("%w: If-None-Match replaced an existing probe marker", ErrOwnerConditionUnsupported)
	} else if !errors.Is(err, ErrExists) {
		return fmt.Errorf("probe conditional create exclusion: %w", err)
	}
	marker, err := b.InspectOwner(ctx, probeKey)
	if err != nil {
		return fmt.Errorf("probe inspect marker: %w", err)
	}
	wrong, err := differentS3ETag(marker.condition)
	if err != nil {
		return fmt.Errorf("%w: malformed probe marker ETag: %v", ErrOwnerConditionUnsupported, err)
	}
	if err := b.deleteOwnerIfMatch(ctx, marker.key, wrong); err == nil {
		return fmt.Errorf("%w: stale If-Match deleted a probe marker", ErrOwnerConditionUnsupported)
	} else if !errors.Is(err, ErrOwnerChanged) {
		return fmt.Errorf("probe stale conditional delete: %w", err)
	}
	after, err := b.InspectOwner(ctx, probeKey)
	if err != nil {
		return fmt.Errorf("%w: marker was not preserved after a rejected stale delete: %w", ErrOwnerConditionUnsupported, err)
	}
	if after.Fingerprint() != marker.Fingerprint() || after.condition != marker.condition {
		return fmt.Errorf("%w: rejected stale delete changed the probe marker generation", ErrOwnerConditionUnsupported)
	}
	if err := b.RemoveOwnerIfUnchanged(ctx, probeKey, after); err != nil {
		return fmt.Errorf("probe conditional cleanup: %w", err)
	}
	cleanup = false
	if _, err := b.InspectOwner(ctx, probeKey); !errors.Is(err, ErrNotFound) {
		return fmt.Errorf("%w: successful conditional cleanup left the probe marker", ErrOwnerConditionUnsupported)
	}
	return nil
}

func (b *S3) inspectOwnerObject(ctx context.Context, key string) (OwnerMarker, string, error) {
	if err := ctx.Err(); err != nil {
		return OwnerMarker{}, "", err
	}
	objectKey, err := b.key(key)
	if err != nil {
		return OwnerMarker{}, "", err
	}
	output, err := b.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b.bucket), Key: aws.String(objectKey)})
	if err != nil {
		return OwnerMarker{}, "", s3Error(err)
	}
	if output == nil || output.Body == nil {
		return OwnerMarker{}, "", errors.New("s3 owner inspection returned no body")
	}
	etag, err := s3ETagCondition(aws.ToString(output.ETag))
	if err != nil {
		_ = output.Body.Close()
		return OwnerMarker{}, "", fmt.Errorf("s3 owner inspection returned an unusable ETag: %w", err)
	}
	owner, inspectErr := inspectOwnerMarker(ctx, objectKey, etag, output.Body)
	closeErr := output.Body.Close()
	if err := errors.Join(inspectErr, closeErr); err != nil {
		return OwnerMarker{}, "", fmt.Errorf("read s3 owner marker: %w", err)
	}
	return owner, etag, nil
}

func s3HTTPStatus(err error) int {
	var response *smithyhttp.ResponseError
	if errors.As(err, &response) {
		return response.HTTPStatusCode()
	}
	return 0
}

// s3ETagCondition returns the RFC 7232 entity-tag form required by the
// If-Match header. S3 response ETags are normally quoted, but some compatible
// services omit the quotes. Reject weak or malformed values rather than
// sending an unenforceable conditional request.
func s3ETagCondition(raw string) (string, error) {
	value := strings.TrimSpace(raw)
	if value == "" || strings.HasPrefix(value, "W/") {
		return "", errors.New("missing or weak ETag")
	}
	value = strings.Trim(value, `"`)
	if value == "" || strings.ContainsAny(value, "\"\\\r\n") {
		return "", errors.New("malformed ETag")
	}
	return `"` + value + `"`, nil
}

func differentS3ETag(raw string) (string, error) {
	condition, err := s3ETagCondition(raw)
	if err != nil {
		return "", err
	}
	value := []byte(condition[1 : len(condition)-1])
	if value[0] == '0' {
		value[0] = '1'
	} else {
		value[0] = '0'
	}
	return `"` + string(value) + `"`, nil
}

func (b *S3) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	objectKey, err := b.key(key)
	if err != nil {
		return nil, err
	}
	output, err := b.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b.bucket), Key: aws.String(objectKey)})
	if err != nil {
		return nil, s3Error(err)
	}
	return output.Body, nil
}

func (b *S3) Stat(ctx context.Context, key string) (Object, error) {
	objectKey, err := b.key(key)
	if err != nil {
		return Object{}, err
	}
	output, err := b.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b.bucket), Key: aws.String(objectKey)})
	if err != nil {
		return Object{}, s3Error(err)
	}
	return Object{Key: key, Size: aws.ToInt64(output.ContentLength), ModTime: aws.ToTime(output.LastModified), ETag: strings.Trim(aws.ToString(output.ETag), "\"")}, nil
}

func (b *S3) Delete(ctx context.Context, key string) error {
	// S3 DELETE is idempotent. HEAD preserves the missing-object error used by
	// Local and Memory without treating authorization failures as absence.
	if _, err := b.Stat(ctx, key); err != nil {
		return err
	}
	objectKey, err := b.key(key)
	if err != nil {
		return err
	}
	_, err = b.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(b.bucket), Key: aws.String(objectKey)})
	return s3Error(err)
}

func (b *S3) List(ctx context.Context, prefix string) ([]Object, error) {
	if err := validateObjectPrefix(prefix); err != nil {
		return nil, err
	}
	input := &s3.ListObjectsV2Input{Bucket: aws.String(b.bucket), Prefix: aws.String(b.prefix + prefix)}
	objects := make([]Object, 0)
	for {
		page, err := b.client.ListObjectsV2(ctx, input)
		if err != nil {
			return nil, s3Error(err)
		}
		for _, object := range page.Contents {
			key := aws.ToString(object.Key)
			if !strings.HasPrefix(key, b.prefix+prefix) || strings.HasSuffix(key, "/") {
				continue
			}
			objects = append(objects, Object{
				Key: strings.TrimPrefix(key, b.prefix), Size: aws.ToInt64(object.Size),
				ModTime: aws.ToTime(object.LastModified), ETag: strings.Trim(aws.ToString(object.ETag), "\""),
			})
		}
		if !aws.ToBool(page.IsTruncated) {
			break
		}
		if aws.ToString(page.NextContinuationToken) == "" || aws.ToString(page.NextContinuationToken) == aws.ToString(input.ContinuationToken) {
			return nil, errors.New("s3 listing did not advance its continuation token")
		}
		input.ContinuationToken = page.NextContinuationToken
	}
	sort.Slice(objects, func(i, j int) bool { return objects[i].Key < objects[j].Key })
	return objects, nil
}

func (b *S3) key(key string) (string, error) {
	clean, err := cleanKey(key)
	if err != nil {
		return "", err
	}
	return b.prefix + clean, nil
}

// prepareBody keeps retries seekable without buffering an entire object in RAM.
// Caller-owned seekable inputs stay open. Only temporary spool files are owned
// here, and remain alive until the SDK has finished the request and its retries.
func (b *S3) prepareBody(ctx context.Context, r io.Reader, size int64) (io.ReadSeeker, int64, func(), error) {
	noop := func() {}
	if size > maxS3PutSize {
		return nil, 0, noop, errors.New("s3 backend single PUT is limited to 5 GiB")
	}
	if seekable, ok := r.(io.ReadSeeker); ok {
		start, err := seekable.Seek(0, io.SeekCurrent)
		if err == nil {
			end, endErr := seekable.Seek(0, io.SeekEnd)
			_, resetErr := seekable.Seek(start, io.SeekStart)
			if err := errors.Join(endErr, resetErr); err != nil {
				return nil, 0, noop, err
			}
			length := end - start
			if length < 0 || length > maxS3PutSize || size >= 0 && size != length {
				return nil, 0, noop, errors.New("s3 backend object size mismatch or exceeds 5 GiB")
			}
			return seekable, length, noop, nil
		}
	}
	tmp, err := os.CreateTemp(b.tempDir, "compactfs-s3-*")
	if err != nil {
		return nil, 0, noop, err
	}
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmp.Name())
	}
	if err := copyObject(ctx, tmp, io.LimitReader(r, maxS3PutSize+1), size); err != nil {
		cleanup()
		return nil, 0, noop, err
	}
	length, err := tmp.Seek(0, io.SeekEnd)
	if err == nil && length > maxS3PutSize {
		err = errors.New("s3 backend single PUT is limited to 5 GiB")
	}
	if err == nil {
		_, err = tmp.Seek(0, io.SeekStart)
	}
	if err != nil {
		cleanup()
		return nil, 0, noop, err
	}
	return tmp, length, cleanup, nil
}

type contextReadSeeker struct {
	contextReader
	seeker io.Seeker
}

// Content-MD5 provides server-checked transport integrity even when the SDK
// signs an HTTPS request with UNSIGNED-PAYLOAD. It is not the chunk identity.
func s3BodyChecksum(ctx context.Context, body io.ReadSeeker, size int64) (string, error) {
	start, err := body.Seek(0, io.SeekCurrent)
	if err != nil {
		return "", err
	}
	hash := md5.New()
	written, readErr := io.Copy(hash, contextReader{ctx: ctx, reader: body})
	_, resetErr := body.Seek(start, io.SeekStart)
	if err := errors.Join(readErr, resetErr, ctx.Err()); err != nil {
		return "", err
	}
	if written != size {
		return "", errors.New("s3 backend input changed size before upload")
	}
	return base64.StdEncoding.EncodeToString(hash.Sum(nil)), nil
}

func (r *contextReadSeeker) Seek(offset int64, whence int) (int64, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.seeker.Seek(offset, whence)
}

func s3Error(err error) error {
	var api smithy.APIError
	if errors.As(err, &api) {
		switch api.ErrorCode() {
		case "NoSuchKey", "NotFound":
			return fmt.Errorf("%w: %w", ErrNotFound, err)
		}
	}
	return err
}

var _ Backend = (*S3)(nil)
var _ ImmutablePutter = (*S3)(nil)
var _ ImmutableOwnerStore = (*S3)(nil)
var _ ImmutableOwnerMaintenance = (*S3)(nil)
var _ OwnerCleanupProber = (*S3)(nil)
