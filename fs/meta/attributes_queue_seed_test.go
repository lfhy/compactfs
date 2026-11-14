package meta

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

type attributesQueueSeedFile struct {
	Path   string `json:"path"`
	Size   int64  `json:"size"`
	Mode   uint32 `json:"mode"`
	SHA256 string `json:"sha256"`
}

type attributesQueueSeedEngine struct {
	Engine           string                       `json:"engine"`
	MetadataRelative string                       `json:"metadata_relative"`
	VolumeID         string                       `json:"volume_id"`
	Generations      []*attributesQueueGeneration `json:"generations"`
	Files            []attributesQueueSeedFile    `json:"files"`
	Verified         bool                         `json:"verified"`
}

type attributesQueueSeedManifest struct {
	Schema             int                                   `json:"schema"`
	Completed          bool                                  `json:"completed"`
	CreatedUTC         time.Time                             `json:"created_utc"`
	TemplateRoot       string                                `json:"template_root"`
	ProducerExecutable string                                `json:"producer_executable"`
	ProducerSHA256     string                                `json:"producer_sha256"`
	Files              int                                   `json:"files"`
	Root               Entry                                 `json:"root"`
	Engines            map[string]*attributesQueueSeedEngine `json:"engines"`
	Error              string                                `json:"error,omitempty"`
}

func attributesQueueRegularHash(path string) (attributesQueueSeedFile, error) {
	file, err := os.Open(path)
	if err != nil {
		return attributesQueueSeedFile{}, err
	}
	defer file.Close()
	before, err := file.Stat()
	if err != nil {
		return attributesQueueSeedFile{}, err
	}
	link, err := os.Lstat(path)
	if err != nil {
		return attributesQueueSeedFile{}, err
	}
	if !before.Mode().IsRegular() || !link.Mode().IsRegular() || !os.SameFile(before, link) {
		return attributesQueueSeedFile{}, fmt.Errorf("seed is not an ordinary regular file: %s", path)
	}
	hash := sha256.New()
	n, err := io.Copy(hash, file)
	if err != nil {
		return attributesQueueSeedFile{}, err
	}
	after, err := file.Stat()
	if err != nil {
		return attributesQueueSeedFile{}, err
	}
	if !os.SameFile(before, after) || before.Size() != after.Size() || before.ModTime() != after.ModTime() || before.Mode() != after.Mode() || n != before.Size() {
		return attributesQueueSeedFile{}, fmt.Errorf("seed file changed during read: %s", path)
	}
	return attributesQueueSeedFile{Size: n, Mode: uint32(before.Mode().Perm()), SHA256: fmt.Sprintf("%x", hash.Sum(nil))}, nil
}

func attributesQueueSeedFiles(root string) ([]attributesQueueSeedFile, error) {
	var files []attributesQueueSeedFile
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		value, err := attributesQueueRegularHash(path)
		if err != nil {
			return err
		}
		value.Path, err = filepath.Rel(root, path)
		if err != nil {
			return err
		}
		files = append(files, value)
		return nil
	})
	return files, err
}

func attributesQueueRelative(path string) bool {
	return path != "" && path != "." && !filepath.IsAbs(path) && filepath.Clean(path) == path && path != ".." && len(path) > 0 && path[0] != os.PathSeparator && !bytes.HasPrefix([]byte(path), []byte(".."+string(os.PathSeparator)))
}

func attributesQueueReadSeed(root, kind string) (*attributesQueueSeedManifest, *attributesQueueSeedEngine, string, error) {
	if !filepath.IsAbs(root) || filepath.Clean(root) != root {
		return nil, nil, "", fmt.Errorf("seed root must be a clean absolute directory")
	}
	info, err := os.Lstat(root)
	if err != nil || !info.IsDir() {
		return nil, nil, "", fmt.Errorf("seed root must be an existing ordinary directory: %v", err)
	}
	path := filepath.Join(root, "manifest.json")
	identity, err := attributesQueueRegularHash(path)
	if err != nil {
		return nil, nil, "", err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, "", err
	}
	if fmt.Sprintf("%x", sha256.Sum256(data)) != identity.SHA256 {
		return nil, nil, "", fmt.Errorf("manifest changed during read")
	}
	var manifest attributesQueueSeedManifest
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(&manifest); err != nil {
		return nil, nil, "", err
	}
	if err = decoder.Decode(new(any)); err != io.EOF {
		return nil, nil, "", fmt.Errorf("manifest has trailing content: %v", err)
	}
	seed := manifest.Engines[kind]
	if manifest.Schema != 1 || !manifest.Completed || manifest.TemplateRoot != root || manifest.Files != attributesQueueFiles || len(manifest.Engines) != 2 || manifest.Engines[EngineNative] == nil || manifest.Engines[EngineBolt] == nil || seed == nil || seed.Engine != kind || !seed.Verified || seed.VolumeID == "" || !attributesQueueRelative(seed.MetadataRelative) || len(seed.Files) == 0 || len(seed.Generations) != 2 {
		return nil, nil, "", fmt.Errorf("incomplete seed manifest")
	}
	for _, generation := range seed.Generations {
		if generation == nil || !generation.CloseCalled || generation.CloseError != "" || generation.ClosedUTC == "" {
			return nil, nil, "", fmt.Errorf("seed generation is not successfully closed")
		}
	}
	for _, file := range seed.Files {
		if !attributesQueueRelative(file.Path) {
			return nil, nil, "", fmt.Errorf("unsafe seed relative path: %q", file.Path)
		}
	}
	return &manifest, seed, identity.SHA256, nil
}

func attributesQueueCheckSeed(root, kind, manifestSHA string, seed *attributesQueueSeedEngine) error {
	manifest, err := attributesQueueRegularHash(filepath.Join(root, "manifest.json"))
	if err != nil {
		return err
	}
	if manifest.SHA256 != manifestSHA {
		return fmt.Errorf("seed manifest changed")
	}
	files, err := attributesQueueSeedFiles(filepath.Join(root, kind))
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(files, seed.Files) {
		return fmt.Errorf("seed files changed: %s", kind)
	}
	return nil
}

// Copy never opens the seed through an Engine. Each destination is a new inode,
// O_EXCL prevents replacement, and source descriptors are ordinary O_RDONLY.
// Copy/hash/fsync and all seed checks are outside the benchmark timer.
func attributesQueueCopySeed(root, kind, manifestSHA string, seed *attributesQueueSeedEngine, destination string) error {
	if destination == root || bytes.HasPrefix([]byte(destination), []byte(root+string(os.PathSeparator))) {
		return fmt.Errorf("copy destination is inside seed root")
	}
	entries, err := os.ReadDir(destination)
	if err != nil {
		return err
	}
	if len(entries) != 0 {
		return fmt.Errorf("copy destination must be empty")
	}
	if err := attributesQueueCheckSeed(root, kind, manifestSHA, seed); err != nil {
		return err
	}
	for _, expected := range seed.Files {
		source := filepath.Join(root, kind, expected.Path)
		target := filepath.Join(destination, expected.Path)
		if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
			return err
		}
		input, err := os.Open(source)
		if err != nil {
			return err
		}
		before, err := input.Stat()
		if err != nil {
			input.Close()
			return err
		}
		link, err := os.Lstat(source)
		if err != nil {
			input.Close()
			return err
		}
		if !link.Mode().IsRegular() || !os.SameFile(before, link) {
			input.Close()
			return fmt.Errorf("copy source is not an ordinary regular file: %s", source)
		}
		output, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, os.FileMode(expected.Mode))
		if err != nil {
			input.Close()
			return err
		}
		hash := sha256.New()
		n, copyErr := io.Copy(io.MultiWriter(output, hash), input)
		after, statErr := input.Stat()
		copyInfo, destStatErr := output.Stat()
		syncErr := output.Sync()
		closeOutErr := output.Close()
		closeInErr := input.Close()
		for _, err := range []error{copyErr, statErr, destStatErr, syncErr, closeOutErr, closeInErr} {
			if err != nil {
				return err
			}
		}
		if !before.Mode().IsRegular() || !os.SameFile(before, after) || before.Size() != after.Size() || before.ModTime() != after.ModTime() || before.Mode() != after.Mode() || os.SameFile(before, copyInfo) || n != expected.Size || fmt.Sprintf("%x", hash.Sum(nil)) != expected.SHA256 {
			return fmt.Errorf("copy identity/bytes mismatch: %s", expected.Path)
		}
		actual, err := attributesQueueRegularHash(target)
		if err != nil {
			return err
		}
		if actual.SHA256 != expected.SHA256 || actual.Size != expected.Size || actual.Mode != expected.Mode {
			return fmt.Errorf("destination copy mismatch: %s", target)
		}
	}
	return attributesQueueCheckSeed(root, kind, manifestSHA, seed)
}

// This is an explicit preparation tool, not an ordinary unit-test side effect.
// Run once using the baseline test ELF, before benchmarking either version:
// COMPACTFS_ATTR_PREPARE_SEEDS=1 COMPACTFS_ATTR_SEED_TEMPLATE_ROOT=<existing-empty-dir>
// -test.run=^TestAttributesQueuePrepareSeeds$ . Failure retains all created files;
// a successful manifest is written O_EXCL only after both fresh-reopen checks.
func TestAttributesQueuePrepareSeeds(t *testing.T) {
	trigger := os.Getenv("COMPACTFS_ATTR_PREPARE_SEEDS")
	if trigger == "" {
		t.Skip("explicit baseline seed preparation only")
	}
	if trigger != "1" {
		t.Fatal("COMPACTFS_ATTR_PREPARE_SEEDS must be 1")
	}
	root := os.Getenv("COMPACTFS_ATTR_SEED_TEMPLATE_ROOT")
	if !filepath.IsAbs(root) || filepath.Clean(root) != root {
		t.Fatal("seed root must be a clean absolute directory")
	}
	info, err := os.Lstat(root)
	if err != nil || !info.IsDir() {
		t.Fatalf("seed root must already be an ordinary directory: %v", err)
	}
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 0 {
		t.Fatalf("seed root must be empty; never replace prior data: entries=%d err=%v", len(entries), err)
	}
	manifest := attributesQueueSeedManifest{Schema: 1, CreatedUTC: time.Now().UTC(), TemplateRoot: root, Files: attributesQueueFiles, Engines: make(map[string]*attributesQueueSeedEngine)}
	defer func() {
		for _, seed := range manifest.Engines {
			for _, generation := range seed.Generations {
				if err := attributesQueueClose(generation); err != nil {
					manifest.Error += "Close: " + err.Error() + "; "
					t.Errorf("close seed: %v", err)
				}
			}
		}
		if t.Failed() {
			manifest.Completed = false
			if manifest.Error == "" {
				manifest.Error = "preparation failed; see original test log"
			}
		}
		name := "manifest.json"
		if !manifest.Completed {
			name = "prepare-failure.json"
		}
		file, err := os.OpenFile(filepath.Join(root, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			t.Errorf("manifest creation: %v", err)
			return
		}
		encodeErr := json.NewEncoder(file).Encode(manifest)
		syncErr := file.Sync()
		closeErr := file.Close()
		for _, err := range []error{encodeErr, syncErr, closeErr} {
			if err != nil {
				t.Errorf("manifest write: %v", err)
			}
		}
	}()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	producer, err := attributesQueueRegularHash(executable)
	if err != nil {
		t.Fatal(err)
	}
	manifest.ProducerExecutable, manifest.ProducerSHA256 = executable, producer.SHA256
	ctx := context.Background()
	for _, kind := range []string{EngineNative, EngineBolt} {
		directory := filepath.Join(root, kind)
		if err := os.Mkdir(directory, 0700); err != nil {
			t.Fatal(err)
		}
		seed := &attributesQueueSeedEngine{Engine: kind, MetadataRelative: "metadata.db"}
		manifest.Engines[kind] = seed
		if kind == EngineNative {
			seed.MetadataRelative = "metadata"
		}
		options := Options{Engine: kind, Path: filepath.Join(directory, seed.MetadataRelative), SyncPolicy: SyncInterval}
		open := func(role string) *attributesQueueGeneration {
			engine, err := Open(options)
			if err != nil {
				t.Fatalf("%s %s Open: %v", kind, role, err)
			}
			generation := &attributesQueueGeneration{Role: role, OpenedUTC: time.Now().UTC().Format(time.RFC3339Nano), engine: engine}
			seed.Generations = append(seed.Generations, generation)
			return generation
		}
		generation := open("prepare-save")
		snapshot, wantRoot := attributesQueueSeed()
		manifest.Root = wantRoot
		if err := (&EngineStore{Engine: generation.engine}).Save(ctx, snapshot); err != nil {
			t.Fatal(err)
		}
		if err := generation.engine.(Syncer).Sync(ctx); err != nil {
			t.Fatal(err)
		}
		namespace, err := OpenNamespace(ctx, generation.engine)
		if err != nil {
			t.Fatal(err)
		}
		if err := attributesQueueVerify(namespace.Snapshot(), wantRoot, nil, nil, time.Time{}, time.Time{}); err != nil {
			t.Fatal(err)
		}
		seed.VolumeID = namespace.VolumeID()
		if err := generation.engine.(Syncer).Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if kind == EngineNative {
			if err := generation.engine.(Compactor).Compact(ctx); err != nil {
				t.Fatal(err)
			}
		}
		if err := attributesQueueClose(generation); err != nil {
			t.Fatal(err)
		}
		generation = open("prepare-fresh-verify")
		fresh, err := OpenNamespace(ctx, generation.engine)
		if err != nil {
			t.Fatal(err)
		}
		if fresh.VolumeID() != seed.VolumeID {
			t.Fatal("seed volume ID changed")
		}
		if err := attributesQueueVerify(fresh.Snapshot(), wantRoot, nil, nil, time.Time{}, time.Time{}); err != nil {
			t.Fatal(err)
		}
		if err := attributesQueueClose(generation); err != nil {
			t.Fatal(err)
		}
		seed.Files, err = attributesQueueSeedFiles(directory)
		if err != nil {
			t.Fatal(err)
		}
		if len(seed.Files) == 0 {
			t.Fatal("seed has no regular files")
		}
		seed.Verified = true
	}
	manifest.Completed = true
}
