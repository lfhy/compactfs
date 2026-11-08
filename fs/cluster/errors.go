// Package cluster provides bounded control RPC and scoped credentials for a
// trusted storage network. It does not supply metadata consensus or replication.
package cluster

import "fmt"

const (
	CodeInvalidArgument   = "invalid_argument"
	CodeUnauthenticated   = "unauthenticated"
	CodePermissionDenied  = "permission_denied"
	CodeNotFound          = "not_found"
	CodeAlreadyExists     = "already_exists"
	CodeConflict          = "conflict"
	CodeResourceExhausted = "resource_exhausted"
	CodeCanceled          = "canceled"
	CodeDeadlineExceeded  = "deadline_exceeded"
	CodeUnavailable       = "unavailable"
	CodeInternal          = "internal"
)

// RPCError is a machine-readable operation error. A transport failure does not
// prove whether an operation committed; callers retain their logical request ID.
type RPCError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *RPCError) Error() string { return fmt.Sprintf("%s: %s", e.Code, e.Message) }

func Error(code, message string) *RPCError { return &RPCError{Code: code, Message: message} }
