//go:build linux

package codecworker

import (
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func fileSocketPair(t *testing.T) (*net.UnixConn, *net.UnixConn) {
	t.Helper()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	var connections [2]*net.UnixConn
	for i, fd := range fds {
		file := os.NewFile(uintptr(fd), "file-test-socket")
		connection, err := net.FileConn(file)
		_ = file.Close()
		if err != nil {
			t.Fatal(err)
		}
		connections[i] = connection.(*net.UnixConn)
		t.Cleanup(func() { _ = connection.Close() })
	}
	return connections[0], connections[1]
}

func descriptorsFor(t *testing.T, path string) int {
	t.Helper()
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, entry := range entries {
		if target, _ := os.Readlink(filepath.Join("/proc/self/fd", entry.Name())); target == path {
			count++
		}
	}
	return count
}

func TestReceiveFileRejectsInvalidRightsWithoutLeaking(t *testing.T) {
	for _, test := range []struct {
		name     string
		writable bool
		count    int
		version  byte
	}{
		{name: "valid", count: 1, version: 1},
		{name: "writable", writable: true, count: 1, version: 1},
		{name: "missing", count: 0, version: 1},
		{name: "multiple", count: 2, version: 1},
		{name: "truncated", count: 20, version: 1},
		{name: "bad-version", count: 1, version: 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "input")
			if err := os.WriteFile(path, []byte("one immutable chunk"), 0o600); err != nil {
				t.Fatal(err)
			}
			flags := os.O_RDONLY
			if test.writable {
				flags = os.O_RDWR
			}
			source, err := os.OpenFile(path, flags, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer source.Close()
			before := descriptorsFor(t, path)
			sender, receiver := fileSocketPair(t)
			fds := make([]int, test.count)
			for i := range fds {
				fds[i] = int(source.Fd())
			}
			var rights []byte
			if len(fds) > 0 {
				rights = unix.UnixRights(fds...)
			}
			if _, _, err := sender.WriteMsgUnix([]byte{test.version}, rights, nil); err != nil {
				t.Fatal(err)
			}
			file, err := receiveFile(receiver)
			if test.name == "valid" {
				if err != nil {
					t.Fatal(err)
				}
				flags, err := unix.FcntlInt(file.Fd(), unix.F_GETFD, 0)
				if err != nil || flags&unix.FD_CLOEXEC == 0 {
					t.Fatalf("received FD is inheritable: %v", err)
				}
				_ = file.Close()
			} else if err == nil {
				_ = file.Close()
				t.Fatal("invalid file rights accepted")
			}
			if after := descriptorsFor(t, path); after != before {
				t.Fatalf("received file descriptors leaked: before=%d after=%d", before, after)
			}
		})
	}
}

func TestReceiveFileHonorsSocketDeadline(t *testing.T) {
	_, receiver := fileSocketPair(t)
	if err := receiver.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	_, err := receiveFile(receiver)
	if timeout, ok := err.(net.Error); !ok || !timeout.Timeout() {
		t.Fatalf("FD receive ignored socket deadline: %v", err)
	}
}

func TestReceiveFilePairRejectsWrongOwnershipWithoutLeaks(t *testing.T) {
	for _, test := range []struct {
		name        string
		outputFlags int
		count       int
	}{
		{"valid", os.O_RDWR, 2}, {"readonly-output", os.O_RDONLY, 2}, {"append-output", os.O_RDWR | os.O_APPEND, 2}, {"missing-output", os.O_RDWR, 1}, {"extra-output", os.O_RDWR, 3},
	} {
		t.Run(test.name, func(t *testing.T) {
			inputPath, outputPath := filepath.Join(t.TempDir(), "input"), filepath.Join(t.TempDir(), "output")
			if err := os.WriteFile(inputPath, []byte("input"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(outputPath, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			input, err := os.Open(inputPath)
			if err != nil {
				t.Fatal(err)
			}
			defer input.Close()
			output, err := os.OpenFile(outputPath, test.outputFlags, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer output.Close()
			before := descriptorsFor(t, outputPath)
			sender, receiver := fileSocketPair(t)
			fds := []int{int(input.Fd())}
			for len(fds) < test.count {
				fds = append(fds, int(output.Fd()))
			}
			if _, _, err := sender.WriteMsgUnix([]byte{2}, unix.UnixRights(fds...), nil); err != nil {
				t.Fatal(err)
			}
			files, err := receiveFiles(receiver, true)
			if test.name == "valid" {
				if err != nil {
					t.Fatal(err)
				}
				for _, file := range files {
					flags, err := unix.FcntlInt(file.Fd(), unix.F_GETFD, 0)
					if err != nil || flags&unix.FD_CLOEXEC == 0 {
						t.Fatalf("inheritable FD: %v", err)
					}
					_ = file.Close()
				}
			} else if err == nil {
				for _, file := range files {
					_ = file.Close()
				}
				t.Fatal("invalid descriptor ownership accepted")
			}
			if after := descriptorsFor(t, outputPath); after != before {
				t.Fatalf("output FD leaked: %d -> %d", before, after)
			}
		})
	}
}
