package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	"github.com/lfhy/compactfs/utils"
)

func authManageFixture(t *testing.T) (string, cluster.Config, *clusterauth.Server, *httptest.Server) {
	t.Helper()
	root := t.TempDir()
	t.Setenv("HOME", root)
	directory := filepath.Join(root, "credentials")
	init := &Command{}
	if err := init.Init("init", "--directory", directory, "--compute-nodes", "0"); err != nil {
		t.Fatal(err)
	}
	if err := init.Run(); err != nil {
		t.Fatal(err)
	}
	cfg, err := cluster.LoadConfig(filepath.Join(directory, "auth.json"))
	if err != nil {
		t.Fatal(err)
	}
	server, err := clusterauth.NewServer(clusterauth.Config{Identity: cfg, StatePath: filepath.Join(root, "auth.db")})
	if err != nil {
		t.Fatal(err)
	}
	http := httptest.NewServer(server)
	t.Cleanup(func() { server.Close(context.Background()); http.Close() })
	return directory, cfg, server, http
}

func writeAuthHAJSON(path string, value any) (result error) {
	if info, err := os.Lstat(path); err == nil && (!info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0) {
		return errors.New("refusing non-regular Auth HA config target")
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	body, err := json.Marshal(value)
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".auth-ha-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if _, err = file.Write(append(body, '\n')); err == nil {
		err = file.Sync()
	}
	if close := file.Close(); err == nil {
		err = close
	}
	if err != nil {
		return err
	}
	if err = os.Rename(file.Name(), path); err != nil {
		return err
	}
	return utils.SyncDir(filepath.Dir(path))
}
