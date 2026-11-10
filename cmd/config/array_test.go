package config

import (
	"encoding/json"
	"github.com/lfhy/compactfs/cmd/storage"
	lfhflag "github.com/lfhy/flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestArrayConfigRedactsMemberCredentials(t *testing.T) {
	file := filepath.Join(t.TempDir(), "volume.toml")
	content := `[storage]
backend_type='array'
[storage.array]
id='files'
level='raid1'
parallel=2
[[storage.array.members]]
id='local'
type='local'
path='~/array-files'
[[storage.array.members]]
id='cloud'
type='s3'
[storage.array.members.s3]
url='s3://bucket/mirror'
access_key_id='secret-ak'
secret_access_key='secret-sk'
[block.storage]
backend_type='array'
[block.storage.array]
id='blocks'
level='ec'
data_shards=2
parity_shards=1
[[block.storage.array.members]]
id='one'
type='memory'
[[block.storage.array.members]]
id='two'
type='memory'
[[block.storage.array.members]]
id='three'
type='memory'
`
	if err := os.WriteFile(file, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}

	command := &Command{}
	if err := command.Init("show", "-c", file); err != nil {
		t.Fatal(err)
	}
	flags := lfhflag.NewFlagSet("test config", lfhflag.ContinueOnError)
	flags.ConfigFile(file)
	if err := flags.Parse(nil); err != nil {
		t.Fatal(err)
	}
	settings := flags.GetConfig().AllSettings()
	storage.RedactS3Credentials(settings, "")
	redacted, err := json.Marshal(settings)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(redacted), "secret-ak") || strings.Contains(string(redacted), "secret-sk") {
		t.Fatal("array member credentials leaked")
	}
	if !strings.Contains(string(redacted), "[redacted]") {
		t.Fatal("array member credentials missing from test config")
	}
}
func TestArrayConfigRedactionHandlesMalformedCredentialValues(t *testing.T) {
	settings := map[string]any{"storage": map[string]any{"array": map[string]any{"members": []any{
		map[string]any{"s3": map[string]any{"secret_access_key": []any{"private-secret"}, "session_token": map[string]any{"bad": "private-token"}}},
	}}}}
	storage.RedactS3Credentials(settings, "")
	data, err := json.Marshal(settings)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "private-") {
		t.Fatal("malformed credential values leaked")
	}
}
