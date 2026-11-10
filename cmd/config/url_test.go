package config

import "testing"

func TestNormalizeServiceURLs(t *testing.T) {
	for _, test := range []struct {
		value  string
		public bool
		want   string
	}{
		{"https://example.test/prefix/", false, "https://example.test/prefix"},
		{"http://127.0.0.1:7420///", false, "http://127.0.0.1:7420"},
		{"example.test/prefix/", true, "https://example.test/prefix"},
	} {
		got, err := NormalizeBaseURL(test.value, test.public)
		if err != nil || got != test.want {
			t.Errorf("NormalizeBaseURL(%q,%v)=%q,%v want %q", test.value, test.public, got, err, test.want)
		}
	}
	if got, err := NormalizeGatewayURL(" host.test:7420/prefix/ "); err != nil || got != "http://host.test:7420/prefix" {
		t.Fatalf("gateway without scheme=%q,%v", got, err)
	}
	for _, value := range []string{"", "ftp://host.test", "http://u:p@host.test", "http://host.test?q=secret", "http://host.test/#fragment", "http:///missing", "bare-host"} {
		if _, err := NormalizeBaseURL(value, false); err == nil {
			t.Errorf("invalid base URL %q accepted", value)
		}
	}
	if _, err := NormalizeGatewayURL(" "); err == nil {
		t.Fatal("empty gateway accepted")
	}
}
