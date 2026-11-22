package data

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/lfhy/compactfs/fs/cluster"
)

const (
	ResponseSignatureHeader = "X-Cpfs-Response-Signature"
	AuthorizationCodeHeader = "X-Cpfs-Authorization-Code"
)

// authorizationCode preserves a machine-readable control-layer failure on the
// otherwise generic HTTP authorization response. The code is advisory: callers
// still rely on the HTTP status and exact object/ticket identity before acting.
func authorizationCode(err error) string {
	var rpc *cluster.RPCError
	if errors.As(err, &rpc) {
		return rpc.Code
	}
	return ""
}

func TransferObject(t Transfer) cluster.ObjectScope {
	return cluster.ObjectScope{ID: t.Descriptor.ObjectID, Size: t.Descriptor.EncodedSize, Hash: t.Descriptor.EncodedHash}
}
func ReceiptBytes(r Receipt) []byte { r.Signature = ""; b, _ := json.Marshal(r); return b }

// ResponseProof binds headers to the exact requested representation and attempt.
// Bulk bytes are checked separately using XXH3, avoiding an additional HMAC pass.
func ResponseProof(r *http.Request, op Operation, t Transfer, h http.Header, status int) []byte {
	p := struct {
		RequestID       string    `json:"request_id"`
		Operation       Operation `json:"operation"`
		Transfer        Transfer  `json:"transfer"`
		Status          int       `json:"status"`
		ContentLength   string    `json:"content_length"`
		ContentEncoding string    `json:"content_encoding"`
		Descriptor      string    `json:"descriptor"`
		Node            string    `json:"node"`
		Storage         string    `json:"storage"`
	}{r.Header.Get(cluster.HeaderRequestID), op, t, status, h.Get("Content-Length"), h.Get("Content-Encoding"), h.Get(DescriptorHeader), h.Get(NodeHeader), h.Get(StorageHeader)}
	if op == Write {
		p.ContentLength = ""
		p.ContentEncoding = ""
	}
	b, _ := json.Marshal(p)
	return b
}
func VerifyResponse(secret string, r *http.Response, op Operation, t Transfer) error {
	if r.Request == nil {
		return errors.New("missing request identity")
	}
	return cluster.VerifyResponseProof(secret, ResponseProof(r.Request, op, t, r.Header, r.StatusCode), r.Header.Get(ResponseSignatureHeader))
}
