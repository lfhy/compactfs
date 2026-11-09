package clustergateway

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const ServicePrefix = "/v1/services/"

const (
	ForwardTimeHeader      = "X-Cpfs-Forward-Time"
	ForwardSignatureHeader = "X-Cpfs-Forward-Signature"
)

// ServiceEndpoint addresses one physical service through a gateway. Append the
// existing service path (for example /v1/control) to this base. Exact routes may
// reach followers for authenticated Raft replication; they grant no authority.
func ServiceEndpoint(gateway, kind, id string) (string, error) {
	base, err := normalizeAddress(gateway)
	if err != nil {
		return "", err
	}
	if !validServiceKind(kind) || !validServiceID(id) {
		return "", errors.New("invalid service route")
	}
	return base + ServicePrefix + kind + "/" + url.PathEscape(id), nil
}

func validServiceKind(kind string) bool {
	return authorityKind(kind) || kind == "data" || kind == "compute"
}
func validServiceID(id string) bool {
	return id != "" && len(id) <= 128 && id != "." && id != ".." && !strings.ContainsAny(id, "/\\\x00\r\n")
}

func physicalServiceRoute(path string) (kind, id, prefix string, err error) {
	parts := strings.SplitN(strings.TrimPrefix(path, ServicePrefix), "/", 3)
	if len(parts) != 3 || !validServiceKind(parts[0]) || !validServiceID(parts[1]) || parts[2] == "" {
		return "", "", "", errors.New("invalid physical service route")
	}
	return parts[0], parts[1], ServicePrefix + parts[0] + "/" + parts[1], nil
}

func forwardMAC(key, target string, r *http.Request) string {
	mac := hmac.New(sha256.New, []byte(key))
	// Bulk bodies retain end-to-end RPC/STS authentication. Signing routing
	// metadata does not buffer, duplicate or consume a streaming request body.
	for _, value := range []string{r.Method, r.URL.EscapedPath(), r.URL.RawQuery, target, r.Header.Get(HopHeader), r.Header.Get(ForwardTimeHeader)} {
		_, _ = mac.Write([]byte(value))
		_, _ = mac.Write([]byte{'\n'})
	}
	return hex.EncodeToString(mac.Sum(nil))
}

func (g *Gateway) verifyForward(r *http.Request) error {
	if r.Header.Get(HopHeader) == "" || g.cfg.Key == "" {
		return nil
	}
	stamp, err := strconv.ParseInt(r.Header.Get(ForwardTimeHeader), 10, 64)
	if err != nil || stamp < time.Now().Add(-30*time.Second).Unix() || stamp > time.Now().Add(30*time.Second).Unix() {
		return errors.New("invalid gateway forwarding timestamp")
	}
	provided, err := hex.DecodeString(r.Header.Get(ForwardSignatureHeader))
	expected, _ := hex.DecodeString(forwardMAC(g.cfg.Key, g.cfg.Advertise, r))
	if err != nil || !hmac.Equal(provided, expected) {
		return errors.New("invalid gateway forwarding signature")
	}
	return nil
}

func clearForwardCredentials(header http.Header) {
	header.Del(KeyHeader)
	header.Del(ForwardTimeHeader)
	header.Del(ForwardSignatureHeader)
}
