package cluster

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lfhy/compactfs/fs/namespace"
)

const (
	ProtocolVersion        = 1
	NamespaceTokenVersion  = 2
	CredentialTokenVersion = 3
	HeaderAccessKey        = "X-Cpfs-Access-Key"
	HeaderSecurityToken    = "X-Cpfs-Security-Token"
	HeaderSignature        = "X-Cpfs-Signature"
	HeaderRequestID        = "X-Cpfs-Request-Id"
	HeaderOperation        = "X-Cpfs-Operation"
	HeaderObjectID         = "X-Cpfs-Object-Id"
	HeaderObjectHash       = "X-Cpfs-Object-Hash"
	HeaderObjectSize       = "X-Cpfs-Object-Size"
	HeaderTargetNode       = "X-Cpfs-Target-Node"
	HeaderSession          = "X-Cpfs-Session"
	HeaderOffset           = "X-Cpfs-Offset"
	maxTokenBytes          = 96 << 10
)

// Credentials are short-lived credentials for exactly one target node and
// bounded grant. SecretAccessKey must never be logged or sent to a data server.
// The trusted-network control response carries it to the caller in plaintext.
// Issuer signs a metadata-approved grant, locally or through an Auth service.
// The caller retains layout, version and permission authority.
type Issuer func(context.Context, string, Grant) (Credentials, error)

// BatchIssuer signs an ordered set of independently approved grants. Each
// grant retains its exact target, objects and expiry. Success returns one
// credential per grant in the same order; failure must return no credentials.
// Callers may invoke it concurrently and retain ownership of the input slice.
type BatchIssuer func(context.Context, string, []Grant) ([]Credentials, error)

type Credentials struct {
	AccessKeyID     string    `json:"access_key_id"`
	SecretAccessKey string    `json:"secret_access_key"`
	SecurityToken   string    `json:"security_token"`
	Expiration      time.Time `json:"expiration"`
}

// ObjectScope authorizes one exact immutable object. Hash is XXH3-128, encoded
// as 32 lowercase hexadecimal characters; it is not cryptographic protection.
type ObjectScope struct {
	ID   string `json:"id"`
	Size int64  `json:"size"`
	Hash string `json:"hash"`
}

// Grant must originate from the metadata authority after permission and layout
// checks. Issuing credentials does not itself protect objects from garbage
// collection or publish a file version.
type Grant struct {
	TargetNodeID       string        `json:"target_node_id"`
	StorageIncarnation string        `json:"storage_incarnation,omitempty"`
	Operation          string        `json:"operation"`
	VolumeID           string        `json:"volume_id,omitempty"`
	NamespaceID        string        `json:"namespace_id,omitempty"`
	OriginAccessKeyID  string        `json:"origin_access_key_id,omitempty"`
	CredentialRevision uint64        `json:"credential_revision,omitempty"`
	PlanID             string        `json:"plan_id"`
	UploadID           string        `json:"upload_id,omitempty"`
	AttemptID          string        `json:"attempt_id,omitempty"`
	Objects            []ObjectScope `json:"objects"`
	Expires            time.Time     `json:"expires"`
}

// NodeKeys are separate offline keys for one node. A node knows only its own
// keys; the issuing authority knows the corresponding copies. ReceiptKey is
// exposed for durable-receipt users and is never used to issue credentials.
type NodeKeys struct {
	TokenKey   string `json:"token_key"`
	SecretKey  string `json:"secret_key"`
	ReceiptKey string `json:"receipt_key"`
}

type AuthorityConfig struct {
	ClusterID   string
	Incarnation string
	AuthEpoch   uint64
	Nodes       map[string]NodeKeys
	MaxTTL      time.Duration
	MaxObjects  int
}

type Authority struct {
	clusterID, incarnation string
	authEpoch              uint64
	nodes                  map[string]NodeKeys
	maxTTL                 time.Duration
	maxObjects             int
}

// Claims are authenticated by the token MAC and checked locally by the target.
type Claims struct {
	Version     int    `json:"version"`
	ClusterID   string `json:"cluster_id"`
	Incarnation string `json:"incarnation"`
	AuthEpoch   uint64 `json:"auth_epoch"`
	Principal   string `json:"principal"`
	AccessKeyID string `json:"access_key_id"`
	Grant       Grant  `json:"grant"`
}

func NewAuthority(cfg AuthorityConfig) (*Authority, error) {
	if cfg.ClusterID == "" || cfg.Incarnation == "" || len(cfg.Nodes) == 0 {
		return nil, errors.New("cluster, incarnation and node keys are required")
	}
	if cfg.MaxTTL <= 0 {
		cfg.MaxTTL = 5 * time.Minute
	}
	if cfg.MaxObjects <= 0 {
		cfg.MaxObjects = 256
	}
	if cfg.MaxObjects > 4096 {
		return nil, errors.New("max objects exceeds 4096")
	}
	if cfg.AuthEpoch == 0 {
		cfg.AuthEpoch = 1
	}
	nodes := make(map[string]NodeKeys, len(cfg.Nodes))
	usedKeys := make(map[string]struct{}, len(cfg.Nodes)*3)
	for id, keys := range cfg.Nodes {
		if id == "" || len(keys.TokenKey) < 32 || len(keys.SecretKey) < 32 || len(keys.ReceiptKey) < 32 {
			return nil, errors.New("node identity and three keys of at least 32 bytes are required")
		}
		if keys.TokenKey == keys.SecretKey || keys.TokenKey == keys.ReceiptKey || keys.SecretKey == keys.ReceiptKey {
			return nil, errors.New("node key purposes must be independent")
		}
		for _, key := range []string{keys.TokenKey, keys.SecretKey, keys.ReceiptKey} {
			if _, exists := usedKeys[key]; exists {
				return nil, errors.New("each node and key purpose requires a distinct key")
			}
			usedKeys[key] = struct{}{}
		}
		nodes[id] = keys
	}
	return &Authority{cfg.ClusterID, cfg.Incarnation, cfg.AuthEpoch, nodes, cfg.MaxTTL, cfg.MaxObjects}, nil
}

// NewSecret returns a high-entropy printable key suitable for an offline
// identity file. It does not register or authorize a principal.
func NewSecret() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b[:]), nil
}

func validateGrant(g Grant, maxObjects int) error {
	if (g.OriginAccessKeyID == "") != (g.CredentialRevision == 0) || len(g.OriginAccessKeyID) > 256 {
		return Error(CodeInvalidArgument, "credential origin and revision must be bound together")
	}
	if !namespace.ValidID(g.NamespaceID) {
		return Error(CodeInvalidArgument, "invalid namespace ID")
	}
	if g.TargetNodeID == "" || g.Operation == "" || g.PlanID == "" || g.Expires.IsZero() {
		return Error(CodeInvalidArgument, "target, operation, plan and expiry are required")
	}
	if len(g.Objects) == 0 || len(g.Objects) > maxObjects {
		return Error(CodeInvalidArgument, "object count exceeds grant bounds")
	}
	var seen map[string]struct{}
	if len(g.Objects) > 8 {
		seen = make(map[string]struct{}, len(g.Objects))
	}
	for i, obj := range g.Objects {
		if obj.ID == "" || len(obj.ID) > 4096 || obj.Size < 0 || !validHash(obj.Hash) {
			return Error(CodeInvalidArgument, "invalid object scope")
		}
		if seen != nil {
			if _, ok := seen[obj.ID]; ok {
				return Error(CodeInvalidArgument, "duplicate object in grant")
			}
			seen[obj.ID] = struct{}{}
		} else {
			for _, previous := range g.Objects[:i] {
				if previous.ID == obj.ID {
					return Error(CodeInvalidArgument, "duplicate object in grant")
				}
			}
		}
	}
	return nil
}

func validHash(value string) bool {
	if len(value) != 32 {
		return false
	}
	for _, c := range value {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func (a *Authority) Issue(principal string, grant Grant) (Credentials, error) {
	if principal == "" {
		return Credentials{}, Error(CodeInvalidArgument, "principal is required")
	}
	if err := validateGrant(grant, a.maxObjects); err != nil {
		return Credentials{}, err
	}
	if remaining := time.Until(grant.Expires); remaining <= 0 || remaining > a.maxTTL {
		return Credentials{}, Error(CodeInvalidArgument, "grant expiry exceeds authority bounds")
	}
	keys, ok := a.nodes[grant.TargetNodeID]
	if !ok {
		return Credentials{}, Error(CodeNotFound, "unknown target node")
	}
	id, err := NewSecret()
	if err != nil {
		return Credentials{}, err
	}
	grant.Objects = append([]ObjectScope(nil), grant.Objects...)
	version := ProtocolVersion
	if grant.NamespaceID != "" {
		version = NamespaceTokenVersion
	}
	if grant.OriginAccessKeyID != "" {
		version = CredentialTokenVersion
	}
	claims := Claims{version, a.clusterID, a.incarnation, a.authEpoch, principal, id, grant}
	body, err := json.Marshal(claims)
	if err != nil {
		return Credentials{}, err
	}
	mac := macFields(keys.TokenKey, "cpfs-token-v1", body)
	token := base64.RawURLEncoding.EncodeToString(body) + "." + base64.RawURLEncoding.EncodeToString(mac)
	if len(token) > maxTokenBytes {
		return Credentials{}, Error(CodeInvalidArgument, "grant token exceeds size limit")
	}
	secret := base64.RawURLEncoding.EncodeToString(macFields(keys.SecretKey, "cpfs-temporary-secret-v1", body))
	return Credentials{id, secret, token, grant.Expires}, nil
}

// VerifyCredentials authenticates token scope for a node and reconstructs its
// temporary signing secret. It never trusts the caller-provided secret field.
func (a *Authority) VerifyCredentials(accessKeyID, token, targetNodeID string) (Claims, string, error) {
	var claims Claims
	if len(token) == 0 || len(token) > maxTokenBytes {
		return claims, "", Error(CodeUnauthenticated, "invalid token")
	}
	bodyPart, macPart, ok := strings.Cut(token, ".")
	if !ok {
		return claims, "", Error(CodeUnauthenticated, "invalid token")
	}
	body, err := base64.RawURLEncoding.DecodeString(bodyPart)
	if err != nil {
		return claims, "", Error(CodeUnauthenticated, "invalid token encoding")
	}
	provided, err := base64.RawURLEncoding.DecodeString(macPart)
	if err != nil {
		return claims, "", Error(CodeUnauthenticated, "invalid token encoding")
	}
	keys, ok := a.nodes[targetNodeID]
	if !ok || !hmac.Equal(provided, macFields(keys.TokenKey, "cpfs-token-v1", body)) {
		return claims, "", Error(CodeUnauthenticated, "invalid token signature")
	}
	if err := json.Unmarshal(body, &claims); err != nil {
		return Claims{}, "", Error(CodeUnauthenticated, "invalid token claims")
	}
	version := ProtocolVersion
	if claims.Grant.NamespaceID != "" {
		version = NamespaceTokenVersion
	}
	if claims.Grant.OriginAccessKeyID != "" {
		version = CredentialTokenVersion
	}
	if claims.Version != version || claims.ClusterID != a.clusterID || claims.Incarnation != a.incarnation || claims.AuthEpoch != a.authEpoch || claims.AccessKeyID != accessKeyID || claims.Grant.TargetNodeID != targetNodeID || claims.Principal == "" {
		return Claims{}, "", Error(CodePermissionDenied, "token identity or authority mismatch")
	}
	if err := validateGrant(claims.Grant, a.maxObjects); err != nil {
		return Claims{}, "", Error(CodePermissionDenied, "invalid grant")
	}
	if !time.Now().Before(claims.Grant.Expires) {
		return Claims{}, "", Error(CodeUnauthenticated, "token expired")
	}
	secret := base64.RawURLEncoding.EncodeToString(macFields(keys.SecretKey, "cpfs-temporary-secret-v1", body))
	return claims, secret, nil
}

// RequestScope contains logical signed fields. URL/Host may change when a
// gateway forwards a request; the receiving service compares these fields with
// the resolved route and object rather than trusting them as routing input.
type RequestScope struct {
	TargetNodeID string
	Operation    string
	Object       ObjectScope
	RequestID    string
}

// IdentityWriteScope is the complete mutable scope of the local-export fast
// write endpoint. Session and offset are separate from RequestScope so the
// established Authority-issued transfer MAC remains wire-compatible.
type IdentityWriteScope struct {
	TargetNodeID string
	Operation    string
	Session      string
	Handle       string
	Offset       int64
	Object       ObjectScope
	RequestID    string
}

type VerifiedRequest struct {
	Claims Claims
	Scope  RequestScope
}

// verifiedRequestContextKey keeps the result of a successful request
// verification on the request that carried it. Data servers use this only
// within one HTTP request to sign the response; it is never persisted or
// reused across requests. The Authority pointer binds the cached secret to
// the exact immutable key/epoch view that verified the request.
type verifiedRequestContextKey struct{}

// verifiedCredentialsContextKey carries the already authenticated STS token
// from an outer HTTP admission layer to the exact request that will validate
// its operation/object signature. It never authorizes a request by itself:
// VerifyRequest still checks scope, expiry and the request MAC. Binding the
// request pointer and immutable Authority avoids re-parsing the same token
// when a Files HTTP transfer first routes by namespace and then validates the
// plan-specific object.
type verifiedCredentialsContextKey struct{}

type verifiedCredentialsContext struct {
	authority  *Authority
	request    *http.Request
	claims     Claims
	secret     string
	accessKey  string
	token      string
	targetNode string
}

// VerifyCredentialsForRequest authenticates the request credentials and keeps
// the derived secret on that exact request for a following VerifyRequest. The
// operation/object scope and request MAC are still checked by VerifyRequest;
// this method only avoids decoding the same STS token twice in one HTTP path.
func (a *Authority) VerifyCredentialsForRequest(req *http.Request, targetNode string) (Claims, error) {
	if req == nil {
		return Claims{}, Error(CodeUnauthenticated, "request is required")
	}
	claims, secret, err := a.VerifyCredentials(req.Header.Get(HeaderAccessKey), req.Header.Get(HeaderSecurityToken), targetNode)
	if err != nil {
		return Claims{}, err
	}
	cached := &verifiedCredentialsContext{
		authority: a, request: req, claims: claims, secret: secret,
		accessKey: req.Header.Get(HeaderAccessKey), token: req.Header.Get(HeaderSecurityToken), targetNode: claims.Grant.TargetNodeID,
	}
	*req = *req.WithContext(context.WithValue(req.Context(), verifiedCredentialsContextKey{}, cached))
	return claims, nil
}

func verifiedCredentials(req *http.Request, authority *Authority, targetNode string) (Claims, string, bool) {
	if req == nil || authority == nil {
		return Claims{}, "", false
	}
	cached, ok := req.Context().Value(verifiedCredentialsContextKey{}).(*verifiedCredentialsContext)
	if !ok || cached == nil || cached.authority != authority || cached.request != req || cached.secret == "" ||
		cached.accessKey != req.Header.Get(HeaderAccessKey) || cached.token != req.Header.Get(HeaderSecurityToken) || cached.targetNode != targetNode ||
		cached.claims.Grant.TargetNodeID != targetNode || !time.Now().Before(cached.claims.Grant.Expires) {
		return Claims{}, "", false
	}
	return cached.claims, cached.secret, true
}

type verifiedRequestContext struct {
	authority  *Authority
	request    *http.Request
	secret     string
	method     string
	accessKey  string
	token      string
	signature  string
	requestID  string
	operation  string
	objectID   string
	objectHash string
	objectSize string
	targetNode string
}

// VerifiedRequestSecret returns the temporary response-signing secret cached
// by VerifyRequest for this HTTP request and Authority. A miss is expected for
// callers that sign a response without first verifying the request and must
// fall back to VerifyCredentials.
func VerifiedRequestSecret(r *http.Request, authority *Authority) (string, bool) {
	cached, ok := verifiedRequestSecretContext(r, authority)
	if !ok {
		return "", false
	}
	return cached.secret, true
}

// VerifiedRequestSecretForScope returns a cached secret only when the caller's
// operation and exact object scope match the request that was verified. Callers
// should use VerifiedRequestContextPresent to distinguish a scope mismatch
// from a standalone request with no prior verification.
func VerifiedRequestSecretForScope(r *http.Request, authority *Authority, scope RequestScope) (string, bool) {
	cached, ok := verifiedRequestSecretContext(r, authority)
	if !ok || cached.targetNode != scope.TargetNodeID || cached.operation != scope.Operation || cached.objectID != scope.Object.ID || cached.objectHash != scope.Object.Hash {
		return "", false
	}
	size, err := strconv.ParseInt(cached.objectSize, 10, 64)
	if err != nil || size != scope.Object.Size {
		return "", false
	}
	if scope.RequestID != "" && cached.requestID != scope.RequestID {
		return "", false
	}
	return cached.secret, true
}

// VerifiedRequestContextPresent reports whether this request carries a
// successful VerifyRequest result for the given Authority. It intentionally
// does not revalidate mutable request fields; callers use it to distinguish a
// changed verified request from a standalone response signer with no request
// verification context.
func VerifiedRequestContextPresent(r *http.Request, authority *Authority) bool {
	if r == nil || authority == nil {
		return false
	}
	cached, ok := r.Context().Value(verifiedRequestContextKey{}).(verifiedRequestContext)
	return ok && cached.authority == authority && cached.secret != ""
}

func verifiedRequestSecretContext(r *http.Request, authority *Authority) (verifiedRequestContext, bool) {
	if r == nil || authority == nil {
		return verifiedRequestContext{}, false
	}
	cached, ok := r.Context().Value(verifiedRequestContextKey{}).(verifiedRequestContext)
	if !ok || cached.authority != authority || cached.request != r || cached.secret == "" ||
		cached.method != r.Method || cached.accessKey != r.Header.Get(HeaderAccessKey) ||
		cached.token != r.Header.Get(HeaderSecurityToken) || cached.signature != r.Header.Get(HeaderSignature) ||
		cached.requestID != r.Header.Get(HeaderRequestID) ||
		cached.operation != r.Header.Get(HeaderOperation) || cached.objectID != r.Header.Get(HeaderObjectID) ||
		cached.objectHash != r.Header.Get(HeaderObjectHash) || cached.objectSize != r.Header.Get(HeaderObjectSize) ||
		cached.targetNode != r.Header.Get(HeaderTargetNode) {
		return verifiedRequestContext{}, false
	}
	return cached, true
}

func SignRequest(req *http.Request, credentials Credentials, scope RequestScope) error {
	if credentials.AccessKeyID == "" || credentials.SecretAccessKey == "" || credentials.SecurityToken == "" || scope.RequestID == "" || !time.Now().Before(credentials.Expiration) {
		return Error(CodeUnauthenticated, "missing or expired credentials")
	}
	if scope.TargetNodeID == "" || scope.Operation == "" || scope.Object.ID == "" || scope.Object.Size < 0 || !validHash(scope.Object.Hash) {
		return Error(CodeInvalidArgument, "invalid signed request scope")
	}
	if req.Header == nil {
		req.Header = make(http.Header)
	}
	req.Header.Set(HeaderAccessKey, credentials.AccessKeyID)
	req.Header.Set(HeaderSecurityToken, credentials.SecurityToken)
	req.Header.Set(HeaderRequestID, scope.RequestID)
	req.Header.Set(HeaderOperation, scope.Operation)
	req.Header.Set(HeaderObjectID, scope.Object.ID)
	req.Header.Set(HeaderObjectHash, scope.Object.Hash)
	sizeText := strconv.FormatInt(scope.Object.Size, 10)
	req.Header.Set(HeaderObjectSize, sizeText)
	req.Header.Set(HeaderTargetNode, scope.TargetNodeID)
	req.Header.Set(HeaderSignature, hex.EncodeToString(requestMACText(credentials.SecretAccessKey, req.Method, credentials.AccessKeyID, credentials.SecurityToken, scope, sizeText)))
	return nil
}

// SignIdentityRequest signs a bounded HTTP request with an already-authenticated
// static identity. It is intentionally separate from SignRequest: static
// identities do not carry an Authority-issued STS token or an object grant.
// Callers must still use a capability-specific endpoint which performs its
// own handle/session and object admission before mutating storage.
func SignIdentityRequest(req *http.Request, accessKeyID, secretAccessKey string, scope IdentityWriteScope) error {
	if req == nil || accessKeyID == "" || len(secretAccessKey) < 32 || scope.RequestID == "" || scope.TargetNodeID == "" || scope.Operation == "" || scope.Session == "" || scope.Handle == "" || scope.Handle != scope.Object.ID || scope.Offset < 0 || scope.Object.Size < 0 || !validHash(scope.Object.Hash) {
		return Error(CodeUnauthenticated, "missing or invalid static identity request")
	}
	if req.Header == nil {
		req.Header = make(http.Header)
	}
	req.Header.Set(HeaderAccessKey, accessKeyID)
	req.Header.Del(HeaderSecurityToken)
	req.Header.Set(HeaderSession, scope.Session)
	req.Header.Set(HeaderOffset, strconv.FormatInt(scope.Offset, 10))
	req.Header.Set(HeaderRequestID, scope.RequestID)
	req.Header.Set(HeaderOperation, scope.Operation)
	req.Header.Set(HeaderObjectID, scope.Object.ID)
	req.Header.Set(HeaderObjectHash, scope.Object.Hash)
	sizeText := strconv.FormatInt(scope.Object.Size, 10)
	req.Header.Set(HeaderObjectSize, sizeText)
	req.Header.Set(HeaderTargetNode, scope.TargetNodeID)
	req.Header.Set(HeaderSignature, hex.EncodeToString(identityWriteMAC(secretAccessKey, req.Method, accessKeyID, scope, sizeText)))
	return nil
}

// VerifyIdentityRequest authenticates a request signed by one of the node's
// static identities and returns the exact signed scope. It does not authorize
// a storage operation; the capability-specific handler must bind that scope
// to its live handle/session and validate the body before calling the core.
func VerifyIdentityRequest(req *http.Request, targetNodeID, operation string, identities map[string]Identity) (Identity, IdentityWriteScope, error) {
	if req == nil || targetNodeID == "" || operation == "" {
		return Identity{}, IdentityWriteScope{}, Error(CodeUnauthenticated, "request is required")
	}
	accessKey := req.Header.Get(HeaderAccessKey)
	identity, ok := identities[accessKey]
	if !ok || identity.Principal == "" || len(identity.SecretAccessKey) < 32 || !identity.Expires.IsZero() && !time.Now().Before(identity.Expires) {
		return Identity{}, IdentityWriteScope{}, Error(CodeUnauthenticated, "unknown or expired static identity")
	}
	if req.Header.Get(HeaderSecurityToken) != "" || req.Header.Get(HeaderTargetNode) != targetNodeID || req.Header.Get(HeaderOperation) != operation || req.Header.Get(HeaderRequestID) == "" {
		return Identity{}, IdentityWriteScope{}, Error(CodePermissionDenied, "static identity request scope mismatch")
	}
	size, err := strconv.ParseInt(req.Header.Get(HeaderObjectSize), 10, 64)
	offset, offsetErr := strconv.ParseInt(req.Header.Get(HeaderOffset), 10, 64)
	if err != nil || size < 0 || offsetErr != nil || offset < 0 {
		return Identity{}, IdentityWriteScope{}, Error(CodeInvalidArgument, "invalid object size or offset")
	}
	scope := IdentityWriteScope{
		TargetNodeID: targetNodeID,
		Operation:    operation,
		Session:      req.Header.Get(HeaderSession),
		Handle:       req.Header.Get(HeaderObjectID),
		Offset:       offset,
		Object:       ObjectScope{ID: req.Header.Get(HeaderObjectID), Size: size, Hash: req.Header.Get(HeaderObjectHash)},
		RequestID:    req.Header.Get(HeaderRequestID),
	}
	if len(scope.Session) > 128 || len(scope.Handle) > 4096 || len(scope.RequestID) > 128 || scope.Session == "" || scope.Handle == "" || !validHash(scope.Object.Hash) {
		return Identity{}, IdentityWriteScope{}, Error(CodeInvalidArgument, "invalid static write scope")
	}
	provided, err := hex.DecodeString(req.Header.Get(HeaderSignature))
	if err != nil || !hmac.Equal(provided, identityWriteMAC(identity.SecretAccessKey, req.Method, accessKey, scope, strconv.FormatInt(size, 10))) {
		return Identity{}, IdentityWriteScope{}, Error(CodeUnauthenticated, "invalid static identity request signature")
	}
	return identity, scope, nil
}

func identityWriteMAC(secret, method, accessKey string, scope IdentityWriteScope, sizeText string) []byte {
	return macTextFields(secret, "cpfs-static-write-v1", method, accessKey, scope.TargetNodeID, scope.Operation, scope.Session, scope.Handle, strconv.FormatInt(scope.Offset, 10), sizeText, scope.Object.Hash, scope.RequestID)
}

// VerifyRequest validates headers against an independently resolved operation
// and exact object. The caller must still validate full body length/XXH3 before
// publishing or delivering bytes; this MAC intentionally does not cover body.
func (a *Authority) VerifyRequest(req *http.Request, targetNodeID, operation string, object ObjectScope) (VerifiedRequest, error) {
	accessKey := req.Header.Get(HeaderAccessKey)
	securityToken := req.Header.Get(HeaderSecurityToken)
	claims, secret, cached := verifiedCredentials(req, a, targetNodeID)
	if !cached {
		var err error
		claims, secret, err = a.VerifyCredentials(accessKey, securityToken, targetNodeID)
		if err != nil {
			return VerifiedRequest{}, err
		}
	}
	if claims.Grant.Operation != operation {
		return VerifiedRequest{}, Error(CodePermissionDenied, "operation outside grant")
	}
	found := false
	for _, candidate := range claims.Grant.Objects {
		if candidate == object {
			found = true
			break
		}
	}
	if !found {
		return VerifiedRequest{}, Error(CodePermissionDenied, "object outside grant")
	}
	size, err := strconv.ParseInt(req.Header.Get(HeaderObjectSize), 10, 64)
	if err != nil {
		return VerifiedRequest{}, Error(CodeInvalidArgument, "invalid object size")
	}
	scope := RequestScope{req.Header.Get(HeaderTargetNode), req.Header.Get(HeaderOperation), ObjectScope{req.Header.Get(HeaderObjectID), size, req.Header.Get(HeaderObjectHash)}, req.Header.Get(HeaderRequestID)}
	if scope.TargetNodeID != targetNodeID || scope.Operation != operation || scope.Object != object || scope.RequestID == "" {
		return VerifiedRequest{}, Error(CodePermissionDenied, "request scope mismatch")
	}
	provided, err := hex.DecodeString(req.Header.Get(HeaderSignature))
	if err != nil || !hmac.Equal(provided, requestMACText(secret, req.Method, accessKey, securityToken, scope, strconv.FormatInt(size, 10))) {
		return VerifiedRequest{}, Error(CodeUnauthenticated, "invalid request signature")
	}
	// The response signer on a data node needs the same derived secret. Keep it
	// on this request only so the successful authorization and response paths do
	// not parse and MAC the immutable token a second time. The caller still
	// performs its independent revocation and transfer-scope checks.
	if req != nil {
		*req = *req.WithContext(context.WithValue(req.Context(), verifiedRequestContextKey{}, verifiedRequestContext{
			authority: a, request: req, secret: secret, method: req.Method,
			accessKey: req.Header.Get(HeaderAccessKey), token: req.Header.Get(HeaderSecurityToken),
			signature: req.Header.Get(HeaderSignature),
			requestID: req.Header.Get(HeaderRequestID), operation: req.Header.Get(HeaderOperation),
			objectID: req.Header.Get(HeaderObjectID), objectHash: req.Header.Get(HeaderObjectHash),
			objectSize: req.Header.Get(HeaderObjectSize), targetNode: req.Header.Get(HeaderTargetNode),
		}))
	}
	return VerifiedRequest{claims, scope}, nil
}

func requestMAC(secret string, req *http.Request, scope RequestScope) []byte {
	return requestMACText(secret, req.Method, req.Header.Get(HeaderAccessKey), req.Header.Get(HeaderSecurityToken), scope, strconv.FormatInt(scope.Object.Size, 10))
}

func requestMACText(secret, method, accessKey, securityToken string, scope RequestScope, sizeText string) []byte {
	return macTextFields(secret, "cpfs-data-request-v1", method, accessKey, securityToken, scope.TargetNodeID, scope.Operation, scope.Object.ID, sizeText, scope.Object.Hash, scope.RequestID)
}

func macFields(secret, label string, fields ...[]byte) []byte {
	mac := hmac.New(sha256.New, []byte(secret))
	writeField(mac, []byte(label))
	for _, field := range fields {
		writeField(mac, field)
	}
	return mac.Sum(nil)
}

// macTextFields preserves macFields' length-prefixed wire format while
// avoiding a temporary []byte conversion for every string field. Request
// authentication carries only text fields and is exercised for every object
// operation, so one assembled input buffer is cheaper than many short-lived
// conversions. The HMAC and field ordering remain unchanged.
func macTextFields(secret, label string, fields ...string) []byte {
	size := 8 + len(label)
	for _, field := range fields {
		size += 8 + len(field)
	}
	input := make([]byte, size)
	offset := 0
	offset = appendTextField(input, offset, label)
	for _, field := range fields {
		offset = appendTextField(input, offset, field)
	}
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(input)
	return mac.Sum(nil)
}

func appendTextField(dst []byte, offset int, field string) int {
	binary.BigEndian.PutUint64(dst[offset:offset+8], uint64(len(field)))
	offset += 8
	offset += copy(dst[offset:], field)
	return offset
}

func writeField(w hash.Hash, data []byte) {
	var length [8]byte
	binary.BigEndian.PutUint64(length[:], uint64(len(data)))
	_, _ = w.Write(length[:])
	_, _ = w.Write(data)
}

// SignReceipt authenticates a service-owned receipt payload; it deliberately
// signs the exact bytes so callers need not assume canonical map JSON.
func SignReceipt(key string, payload []byte) string {
	return hex.EncodeToString(macFields(key, "cpfs-durable-receipt-v1", payload))
}
func VerifyReceipt(key string, payload []byte, signature string) error {
	provided, err := hex.DecodeString(signature)
	if err != nil || !hmac.Equal(provided, macFields(key, "cpfs-durable-receipt-v1", payload)) {
		return fmt.Errorf("%w: invalid durable receipt", Error(CodeUnauthenticated, "receipt signature mismatch"))
	}
	return nil
}

// SignResponseProof authenticates a bounded response description, excluding
// body bytes. Keep its purpose separate from durable storage receipts.
func SignResponseProof(key string, payload []byte) string {
	return hex.EncodeToString(macFields(key, "cpfs-data-response-v1", payload))
}

func VerifyResponseProof(key string, payload []byte, signature string) error {
	provided, err := hex.DecodeString(signature)
	if err != nil || !hmac.Equal(provided, macFields(key, "cpfs-data-response-v1", payload)) {
		return Error(CodeUnauthenticated, "response signature mismatch")
	}
	return nil
}
