package clustergateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"
)

func callJSON(ctx context.Context, client *http.Client, endpoint, key string, in, out any) error {
	method := http.MethodGet
	var body io.Reader
	if in != nil {
		data, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
		method = http.MethodPost
	}
	request, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return err
	}
	if in != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if key != "" {
		request.Header.Set(KeyHeader, key)
	}
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return statusError(response)
	}
	decoder := json.NewDecoder(io.LimitReader(response.Body, maxStateBytes+1))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(out); err != nil {
		return err
	}
	var extra any
	if decoder.Decode(&extra) != io.EOF {
		return errors.New("invalid gateway response")
	}
	return nil
}

// Each helper owns a short-lived transport. Services should renew their lease
// with Register; renewal must originate at that service, never from gossip.
func managementCall(ctx context.Context, gateway, key, path string, in, out any) error {
	base, err := normalizeAddress(gateway)
	if err != nil {
		return err
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	defer transport.CloseIdleConnections()
	call, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return callJSON(call, &http.Client{Transport: transport}, base+ManagementPrefix+path, key, in, out)
}

// Join asks gateway A to exchange membership with target B. Both become peers.
func Join(ctx context.Context, gateway, target, key string) error {
	var state State
	return managementCall(ctx, gateway, key, "join", struct {
		Target string `json:"target"`
	}{target}, &state)
}

func Register(ctx context.Context, gateway string, registration Registration, key string) (Service, error) {
	var service Service
	err := managementCall(ctx, gateway, key, "register", registration, &service)
	return service, err
}

func Discover(ctx context.Context, gateway, key string) (State, error) {
	var state State
	err := managementCall(ctx, gateway, key, "discover", nil, &state)
	return state, err
}
