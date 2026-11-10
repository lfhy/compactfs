package config

import (
	"fmt"
	"net/url"
	"strings"
)

// NormalizeBaseURL validates an HTTP(S) service base URL, preserving its path
// prefix. Public addresses without a scheme default to HTTPS.
func NormalizeBaseURL(value string, public bool) (string, error) {
	if public && !strings.Contains(value, "://") {
		value = "https://" + value
	}
	u, err := url.Parse(value)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("无效 http(s) base URL %q", value)
	}
	return strings.TrimRight(u.String(), "/"), nil
}

// NormalizeGatewayURL accepts a gateway host or HTTP(S) base URL. Bare hosts
// default to the trusted-network HTTP transport.
func NormalizeGatewayURL(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", fmt.Errorf("gw 地址不能为空")
	}
	if !strings.Contains(value, "://") {
		value = "http://" + value
	}
	return NormalizeBaseURL(value, false)
}
