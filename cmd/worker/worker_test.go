package worker

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWorkerPredictionConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(path, []byte("[worker]\ncheck='entropy'\nsample_size='64KiB'\nentropy_threshold=7.99\n"), 0600); err != nil {
		t.Fatal(err)
	}
	worker := &Command{}
	if err := worker.Init("--config", path, "--socket", "/tmp/compactfs-prediction-test.sock"); err != nil {
		t.Fatal(err)
	}
	predictor, err := worker.opts.prediction.Build()
	if err != nil {
		t.Fatal(err)
	}
	if got := predictor.Options(); got.Mode != "entropy" || got.SampleBytes != 64<<10 {
		t.Fatalf("worker prediction config: %+v", worker.opts.prediction)
	}
	if err := worker.Init("--config", path, "--socket", "/tmp/compactfs-prediction-test.sock", "--deflate-ratio", "NaN"); err == nil {
		t.Fatal("invalid prediction threshold accepted")
	}
}
