package backend

import (
	"context"
	"crypto/md5"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"sort"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

// Single-request uploads keep conditional publication atomic. Compactfs chunks
// are normally much smaller; multipart upload is not used by this backend.
const maxS3PutSize int64 = 5 << 30

// S3Config selects an existing bucket in AWS S3 or a compatible object store.
// Empty Region uses the SDK configuration, then us-east-1. Empty Credentials
// uses the SDK's environment/shared-file/workload-identity credential chain.
type S3Config struct {
	Bucket       string
	Region       string
	Endpoint     string
	Prefix       string
	UsePathStyle bool
	// TempDir holds temporary uploads for non-seekable readers. Empty uses the
	// system temporary directory. The files are closed and removed before return.
	TempDir     string
	Credentials aws.CredentialsProvider
	HTTPClient  aws.HTTPClient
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
	if cfg.Bucket == "" || strings.ContainsAny(cfg.Bucket, "/\\\x00 \t\r\n") {
		return nil, errors.New("s3 backend requires a bucket name")
	}
	prefix := ""
	if cfg.Prefix != "" {
		var err error
		prefix, err = cleanKey(strings.TrimSuffix(cfg.Prefix, "/"))
		if err != nil {
			return nil, fmt.Errorf("s3 prefix: %w", err)
		}
		prefix += "/"
	}
	if cfg.Endpoint != "" {
		endpoint, err := url.Parse(cfg.Endpoint)
		if err != nil || (endpoint.Scheme != "http" && endpoint.Scheme != "https") || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" {
			return nil, errors.New("s3 endpoint must be an http(s) URL without credentials, query or fragment")
		}
	}
	var options []func(*awsconfig.LoadOptions) error
	if cfg.Region != "" {
		options = append(options, awsconfig.WithRegion(cfg.Region))
	}
	if cfg.Credentials != nil {
		options = append(options, awsconfig.WithCredentialsProvider(cfg.Credentials))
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
	return &S3{client: client, bucket: cfg.Bucket, prefix: prefix, tempDir: cfg.TempDir}, nil
}

func (b *S3) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	return b.put(ctx, key, r, size, false)
}

func (b *S3) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	return b.put(ctx, key, r, size, true)
}

func (b *S3) put(ctx context.Context, key string, r io.Reader, size int64, immutable bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	objectKey, err := b.key(key)
	if err != nil {
		return err
	}
	body, length, cleanup, err := b.prepareBody(ctx, r, size)
	if err != nil {
		return err
	}
	defer cleanup()
	checksum, err := s3BodyChecksum(ctx, body, length)
	if err != nil {
		return err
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
	_, err = b.client.PutObject(ctx, input)
	if immutable {
		var api smithy.APIError
		if errors.As(err, &api) && api.ErrorCode() == "PreconditionFailed" {
			return fmt.Errorf("%w: %w", ErrExists, err)
		}
	}
	return s3Error(err)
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
