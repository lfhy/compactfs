package config

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestConfigShowRedactsS3Credentials(t *testing.T) {
	config := filepath.Join(t.TempDir(), "config.toml")
	content := `[storage.s3]
bucket = 'visible-bucket'
access_key_id = 'private-files-ak'
secret_access_key = 'private-files-sk'
session_token = 'private-files-token'
[block.storage.s3]
access_key_id = 'private-blocks-ak'
secret_access_key = 'private-blocks-sk'
session_token = 'private-blocks-token'
`
	if err := os.WriteFile(config, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, jsonOutput := range []bool{false, true} {
		command := &Command{}
		args := []string{"show", "--config", config}
		if jsonOutput {
			args = append(args, "--json")
		}
		if err := command.Init(args...); err != nil {
			t.Fatal(err)
		}
		output, err := os.CreateTemp(t.TempDir(), "config-show-*")
		if err != nil {
			t.Fatal(err)
		}
		func() {
			stdout := os.Stdout
			os.Stdout = output
			defer func() { os.Stdout = stdout }()
			err = command.Run()
		}()
		_ = output.Close()
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(output.Name())
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(data, []byte("private-")) || bytes.Count(data, []byte("[redacted]")) != 6 || !bytes.Contains(data, []byte("visible-bucket")) {
			t.Fatal("config show did not redact all S3 credentials while preserving location")
		}
		if jsonOutput && !json.Valid(data) {
			t.Fatal("redacted config show produced invalid JSON")
		}
	}
	data, err := os.ReadFile(config)
	if err != nil || string(data) != content {
		t.Fatal("config show changed the stored credentials")
	}
}
