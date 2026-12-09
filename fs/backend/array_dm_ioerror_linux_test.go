//go:build linux

package backend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// TestArrayMemberDeviceIOErrorFailsClosedAndRecovers places exactly one array
// member on a real ext4 file system backed by a device-mapper device. After a
// seeded object, the linear table is replaced with the `error` target while the
// file system stays mounted, so the kernel returns EIO/EROFS to that member and
// not to any other member. The test covers raid1/5/6/10/50/60/ec (raid0 stays
// excluded because one lost member is unrecoverable) and requires:
//
//   - the selecting write fails with ErrArrayUnavailable at the member's first
//     write-side access and no member publishes a commit record;
//   - a seeded object is still readable across the failed member;
//   - an independent stripe keeps writing because only one physical member
//     failed;
//   - after the linear table is restored, the damaged file system is fsck'd and
//     remounted, that same write succeeds, every selected member holds its
//     shard, and a freshly opened array reads everything back.
//
// This is same-host real block-device IO-error evidence. It is not a physical
// hot swap, torn write, background rebuild, cross-host or power-loss result.
// The denial is observed before part publication, so this does not yet prove a
// partially uploaded stripe is rolled back by a later device error.
func TestArrayMemberDeviceIOErrorFailsClosedAndRecovers(t *testing.T) {
	base := os.Getenv("CPFS_ARRAY_DM_ROOT")
	if base == "" {
		t.Skip("set CPFS_ARRAY_DM_ROOT to an isolated disk2/disk4 directory; the test needs root, losetup, dmsetup and mount")
	}
	if os.Geteuid() != 0 {
		t.Skip("device-mapper IO-error injection requires root")
	}
	for _, binary := range []string{"losetup", "dmsetup", "mkfs.ext4", "mount", "umount", "e2fsck"} {
		if _, err := exec.LookPath(binary); err != nil {
			t.Skipf("device-mapper IO-error injection requires %s: %v", binary, err)
		}
	}
	base, err := filepath.Abs(base)
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := filepath.EvalSymlinks(base)
	if err != nil || resolved != base {
		t.Fatalf("artifact root must be an existing symlink-free directory: %s %v", base, err)
	}
	if !(strings.HasPrefix(base, "/srv/compactfs-xfs/disk2/") || strings.HasPrefix(base, "/srv/compactfs-xfs/disk4/")) {
		t.Fatalf("artifact root must be an isolated disk2/disk4 descendant: %s", base)
	}
	info, err := os.Stat(base)
	if err != nil || !info.IsDir() {
		t.Fatalf("artifact root must be an existing directory: %v", err)
	}
	cases := []struct {
		level          string
		n, group, k, m int
	}{
		{"raid1", 3, 0, 0, 0}, {"raid5", 4, 0, 0, 0}, {"raid6", 5, 0, 0, 0},
		{"raid10", 6, 0, 0, 0}, {"raid50", 6, 3, 0, 0}, {"raid60", 8, 4, 0, 0}, {"ec", 6, 0, 4, 2},
	}
	for _, c := range cases {
		t.Run(c.level, func(t *testing.T) {
			root, err := os.MkdirTemp(base, "array-dm-ioerror-"+c.level+"-")
			if err != nil {
				t.Fatal(err)
			}
			temp := filepath.Join(root, "tmp")
			if err := os.MkdirAll(temp, 0o700); err != nil {
				t.Fatal(err)
			}
			t.Logf("retained device-mapper IO-error evidence: %s", root)
			ctx := context.Background()
			faulty := newDMIOMember(t, root)
			directories := make([]string, c.n)
			directories[0] = faulty.memberDirectory
			for i := 1; i < len(directories); i++ {
				directories[i] = filepath.Join(root, fmt.Sprintf("member-%d", i))
			}
			options := ArrayOptions{ID: "dm-ioerror-" + c.level, Level: c.level, GroupSize: c.group, DataShards: c.k, ParityShards: c.m, TempDir: temp}
			locals := make([]*Local, len(directories))
			for i, directory := range directories {
				local, err := NewLocal(directory)
				if err != nil {
					t.Fatal(err)
				}
				locals[i] = local
				options.Members = append(options.Members, ArrayMember{ID: fmt.Sprintf("m%d", i), Backend: local})
			}
			a, err := NewArray(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			seed, next, other := localArrayKeys(t, a)
			seedBody := []byte("seeded on the device-backed member before the " + c.level + " IO fault")
			nextBody := []byte("must be rejected while the member device returns IO errors")
			if err := a.Put(ctx, seed, bytes.NewReader(seedBody), int64(len(seedBody))); err != nil {
				t.Fatalf("seed write before the IO fault: %v", err)
			}
			if _, err := locals[0].Stat(ctx, arrayPrefix+"superblock"); err != nil {
				t.Fatalf("device-backed member has no array superblock before the fault: %v", err)
			}

			faulty.injectError(t)
			err = a.Put(ctx, next, bytes.NewReader(nextBody), int64(len(nextBody)))
			if !errors.Is(err, ErrArrayUnavailable) {
				t.Fatalf("write selecting the failing device err=%v, want ErrArrayUnavailable", err)
			}
			text := strings.ToLower(err.Error())
			if !strings.Contains(text, "input/output error") && !strings.Contains(text, "read-only file system") {
				t.Fatalf("write did not surface a real kernel IO denial: %v", err)
			}
			t.Logf("real member-device denial for key %q: %v", next, err)
			for i := range locals {
				if object, statErr := locals[i].Stat(ctx, arrayRecordKey(next)); !errors.Is(statErr, ErrNotFound) {
					t.Fatalf("member %d published a rejected record after the IO fault: object=%+v err=%v", i, object, statErr)
				}
			}
			if got := readArray(t, a, seed); !bytes.Equal(got, seedBody) {
				t.Fatalf("degraded read across the failing device differs: %q", got)
			}
			if other != "" {
				otherBody := []byte("independent stripe keeps writing during the single-device fault")
				if err := a.Put(ctx, other, bytes.NewReader(otherBody), int64(len(otherBody))); err != nil {
					t.Fatalf("independent stripe blocked by a single failed device: %v", err)
				}
				if got := readArray(t, a, other); !bytes.Equal(got, otherBody) {
					t.Fatalf("independent stripe readback differs: %q", got)
				}
			}

			faulty.recover(t)
			if err := a.Repair(ctx, seed); err != nil {
				t.Fatalf("repair the recovered device-backed member: %v", err)
			}
			if _, err := locals[0].Stat(ctx, arrayPrefix+"superblock"); err != nil {
				t.Fatalf("recovered member lacks an array superblock: %v", err)
			}
			if err := a.Put(ctx, next, bytes.NewReader(nextBody), int64(len(nextBody))); err != nil {
				t.Fatalf("write after the device recovered: %v", err)
			}
			assertLocalShards(t, a, locals, next)
			if got := readArray(t, a, next); !bytes.Equal(got, nextBody) {
				t.Fatalf("post-recovery readback differs: %q", got)
			}
			if got := readArray(t, a, seed); !bytes.Equal(got, seedBody) {
				t.Fatalf("repaired seed readback differs: %q", got)
			}

			reopenTemp := filepath.Join(root, "tmp-reopen")
			if err := os.MkdirAll(reopenTemp, 0o700); err != nil {
				t.Fatal(err)
			}
			reopen := ArrayOptions{ID: "dm-ioerror-" + c.level, Level: c.level, GroupSize: c.group, DataShards: c.k, ParityShards: c.m, TempDir: reopenTemp}
			for i := range locals {
				reopen.Members = append(reopen.Members, ArrayMember{ID: fmt.Sprintf("m%d", i), Backend: locals[i]})
			}
			reopened, err := NewArray(ctx, reopen)
			if err != nil {
				t.Fatalf("reopen array after the IO error recovery: %v", err)
			}
			for _, want := range []struct {
				key  string
				body []byte
			}{{seed, seedBody}, {next, nextBody}} {
				if got := readArray(t, reopened, want.key); !bytes.Equal(got, want.body) {
					t.Fatalf("reopened %q readback differs: %q", want.key, got)
				}
			}
		})
	}
}

type dMIOMember struct {
	root            string
	name            string
	image           string
	loop            string
	device          string
	mountPoint      string
	memberDirectory string
	sectors         int64
	mounted         bool
	mapperLoaded    bool
}

func newDMIOMember(t *testing.T, root string) *dMIOMember {
	t.Helper()
	return newDMIOMemberNamed(t, root, "member-0")
}

// newDMIOMemberNamed creates one independent loop+dm+ext4 member. A test that
// needs two real devices must use distinct names so their mapper names, loop
// images and mount points never alias.
func newDMIOMemberNamed(t *testing.T, root, name string) *dMIOMember {
	t.Helper()
	member := &dMIOMember{root: root, name: name}
	member.image = filepath.Join(root, name+".img")
	member.device = "/dev/mapper/" + dmIOMemberName(root, name)
	member.mountPoint = filepath.Join(root, name+"-mnt")
	member.memberDirectory = filepath.Join(member.mountPoint, name)
	file, err := os.OpenFile(member.image, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Truncate(128 << 20); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	member.loop = strings.TrimSpace(dmIOCommand(t, "losetup", "--find", "--show", member.image))
	if member.loop == "" {
		t.Fatal("losetup returned an empty loop device")
	}
	info, err := os.Stat(member.image)
	if err != nil {
		t.Fatal(err)
	}
	member.sectors = info.Size() / 512
	t.Cleanup(func() { member.cleanup(t) })
	if err := member.withTable("linear"); err != nil {
		t.Fatalf("create the healthy linear table: %v", err)
	}
	dmIOCommand(t, "mkfs.ext4", "-q", "-F", member.device)
	if err := os.MkdirAll(member.mountPoint, 0o700); err != nil {
		t.Fatal(err)
	}
	dmIOCommand(t, "mount", "-o", "errors=continue", member.device, member.mountPoint)
	member.mounted = true
	if err := os.MkdirAll(member.memberDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	return member
}

func (m *dMIOMember) injectError(t *testing.T) {
	t.Helper()
	if m.mapperLoaded {
		dmIOCommand(t, "dmsetup", "suspend", strings.TrimPrefix(m.device, "/dev/mapper/"))
	}
	if err := m.load("error"); err != nil {
		t.Fatalf("load the error table: %v", err)
	}
	dmIOCommand(t, "dmsetup", "resume", strings.TrimPrefix(m.device, "/dev/mapper/"))
	m.mapperLoaded = true
}

func (m *dMIOMember) injectFlakey(t *testing.T, up, down time.Duration) {
	t.Helper()
	if m.mapperLoaded {
		dmIOCommand(t, "dmsetup", "suspend", strings.TrimPrefix(m.device, "/dev/mapper/"))
	}
	if err := m.loadFlakey(up, down); err != nil {
		t.Fatalf("load the dm-flakey table: %v", err)
	}
	dmIOCommand(t, "dmsetup", "resume", strings.TrimPrefix(m.device, "/dev/mapper/"))
	m.mapperLoaded = true
}

// recover restores the healthy linear table. The kernel marks the file system
// emergency read-only after the injected metadata/data write fails, so the
// mounted file system must be unmounted before the table can be replaced; that
// is itself part of the operator recovery this test records.
func (m *dMIOMember) recover(t *testing.T) {
	t.Helper()
	dmIOCommand(t, "umount", m.mountPoint)
	m.mounted = false
	dmIOCommand(t, "dmsetup", "suspend", strings.TrimPrefix(m.device, "/dev/mapper/"))
	if err := m.load("linear"); err != nil {
		t.Fatalf("reload the linear table: %v", err)
	}
	dmIOCommand(t, "dmsetup", "resume", strings.TrimPrefix(m.device, "/dev/mapper/"))
	output, err := dmIOCombined("e2fsck", "-f", "-y", m.device)
	if err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || (exitErr.ExitCode() != 1 && exitErr.ExitCode() != 2) {
			t.Fatalf("fsck the faulted member device: %v; output=%s", err, output)
		}
	}
	dmIOCommand(t, "mount", "-o", "errors=continue", m.device, m.mountPoint)
	m.mounted = true
	if _, err := os.Stat(m.memberDirectory); err != nil {
		t.Fatalf("recovered member directory is missing: %v", err)
	}
}

// assertError proves the device-mapper error table is live with a direct
// block-device read. A mounted ext4 may still satisfy reads from its page cache,
// so read-path assertions must not rely on the table alone.
func (m *dMIOMember) assertError(t *testing.T) {
	t.Helper()
	if !m.waitBlockError(5 * time.Second) {
		t.Fatalf("dm device %s never returned EIO during the fault window", m.device)
	}
}

// waitBlockError polls the block device directly. A mounted ext4 may satisfy
// cached reads while the underlying flakey table is in its down window, so this
// is the only reliable observation that the real kernel target is failing.
func (m *dMIOMember) waitBlockError(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		// The block-device page cache can satisfy an ordinary read even while
		// the flakey target is in its down window. O_DIRECT with an mmap-backed
		// page-aligned buffer forces the read through the target.
		fd, err := unix.Open(m.device, unix.O_RDONLY|unix.O_DIRECT|unix.O_CLOEXEC, 0)
		if err != nil {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		buffer, mapErr := unix.Mmap(-1, 0, 4096, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_ANON|unix.MAP_PRIVATE)
		if mapErr != nil {
			_ = unix.Close(fd)
			time.Sleep(20 * time.Millisecond)
			continue
		}
		_, readErr := unix.Pread(fd, buffer, 0)
		_ = unix.Munmap(buffer)
		_ = unix.Close(fd)
		if errors.Is(readErr, syscall.EIO) {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return false
}

func (m *dMIOMember) clearPageCache(t *testing.T) {
	t.Helper()
	evictDMIOMemberCache(t, m)
}

// evictDMIOMemberCache drops clean page-cache pages for every file below a
// mounted member. The files were already made durable by the Local backend, so
// the advisory DONTNEED cannot lose acknowledged data; it only forces later
// reads to cross the error device-mapper table.
func evictDMIOMemberCache(t *testing.T, m *dMIOMember) {
	t.Helper()
	walkErr := filepath.Walk(m.memberDirectory, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		file, err := os.Open(path)
		if err != nil {
			return err
		}
		fadviseErr := unix.Fadvise(int(file.Fd()), 0, 0, unix.FADV_DONTNEED)
		closeErr := file.Close()
		if fadviseErr != nil {
			return fadviseErr
		}
		return closeErr
	})
	if walkErr != nil {
		t.Fatalf("evict dm member page cache %s: %v", m.memberDirectory, walkErr)
	}
}

func (m *dMIOMember) withTable(kind string) error {
	command := exec.Command("dmsetup", "create", strings.TrimPrefix(m.device, "/dev/mapper/"))
	command.Stdin = strings.NewReader(m.table(kind) + "\n")
	output, err := command.CombinedOutput()
	if err != nil {
		return fmt.Errorf("dmsetup create %s: %v; %s", kind, err, output)
	}
	m.mapperLoaded = true
	return nil
}

func (m *dMIOMember) load(kind string) error {
	table := m.table(kind)
	return m.loadTable(table)
}

func (m *dMIOMember) loadTable(table string) error {
	command := exec.Command("dmsetup", "load", strings.TrimPrefix(m.device, "/dev/mapper/"))
	command.Stdin = strings.NewReader(table + "\n")
	output, err := command.CombinedOutput()
	if err != nil {
		return fmt.Errorf("dmsetup load %q: %v; %s", table, err, output)
	}
	return nil
}

// loadFlakey alternates between healthy and failing I/O windows on the real
// loop backing device. dm-flakey starts with the up window, then returns EIO
// for every read and write during the down window. It is a same-host kernel
// fault, not a physical hot swap or torn-write qualification.
func (m *dMIOMember) loadFlakey(up, down time.Duration) error {
	if up < time.Second || down < time.Second {
		return fmt.Errorf("dm-flakey windows must be at least 1s")
	}
	// The kernel target takes whole seconds, not milliseconds.
	return m.loadTable(fmt.Sprintf("0 %d flakey %s 0 %d %d", m.sectors, m.loop, int64(up/time.Second), int64(down/time.Second)))
}

func (m *dMIOMember) table(kind string) string {
	if kind == "error" {
		return fmt.Sprintf("0 %d error", m.sectors)
	}
	return fmt.Sprintf("0 %d linear %s 0", m.sectors, m.loop)
}

func (m *dMIOMember) cleanup(t *testing.T) {
	t.Helper()
	name := strings.TrimPrefix(m.device, "/dev/mapper/")
	if m.mounted {
		if output, err := dmIOCombined("umount", m.mountPoint); err != nil {
			t.Logf("cleanup: unmount %s: %v; %s", m.mountPoint, err, output)
		}
	}
	if m.mapperLoaded {
		dmIOCombined("dmsetup", "remove", "-f", name)
	}
	if m.loop != "" {
		dmIOCombined("losetup", "-d", m.loop)
	}
}

func dmIOName(root string) string {
	suffix := dmIOSuffix(filepath.Base(root))
	if len(suffix) > 20 {
		suffix = suffix[len(suffix)-20:]
	}
	return "cpfsio" + strconv.Itoa(os.Getpid()) + suffix
}

func dmIOMemberName(root, name string) string {
	suffix := dmIOSuffix(name)
	if suffix == "" {
		suffix = "member"
	}
	return dmIOName(root) + "m" + suffix
}

func dmIOSuffix(value string) string {
	return strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			return r
		}
		return -1
	}, strings.ToLower(value))
}

func dmIOCommand(t *testing.T, name string, args ...string) string {
	t.Helper()
	output, err := dmIOCombined(name, args...)
	if err != nil {
		t.Fatalf("%s %s: %v; %s", name, strings.Join(args, " "), err, output)
	}
	return output
}

func dmIOCombined(name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	command := exec.CommandContext(ctx, name, args...)
	output, err := command.CombinedOutput()
	return string(output), err
}
