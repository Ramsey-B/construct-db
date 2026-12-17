//go:build linux

package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/sys/unix"
)

// OpenQueryProcessGuard never creates or repairs the directory. Provision it
// private (0700), same-host and persistent across supervisor/container restart.
// Only allowlisted local Linux filesystems are accepted; NFS/SMB/FUSE are not.
func OpenQueryProcessGuard(directory, domain string) (*QueryProcessGuard, error) {
	if !filepath.IsAbs(directory) || !identifier.MatchString(domain) {
		return nil, ErrEvidence
	}
	fd, err := unix.Open(directory, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), directory)
	fail := func(e error) (*QueryProcessGuard, error) { f.Close(); return nil, e }
	var stat unix.Stat_t
	if err = unix.Fstat(fd, &stat); err != nil {
		return fail(err)
	}
	if stat.Uid != uint32(os.Geteuid()) || stat.Mode&077 != 0 {
		return fail(ErrEvidence)
	}
	var fs unix.Statfs_t
	if err = unix.Fstatfs(fd, &fs); err != nil {
		return fail(err)
	}
	switch uint64(fs.Type) {
	case unix.EXT4_SUPER_MAGIC, unix.XFS_SUPER_MAGIC, unix.BTRFS_SUPER_MAGIC, unix.TMPFS_MAGIC, unix.OVERLAYFS_SUPER_MAGIC:
	default:
		return fail(ErrEvidence)
	}
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil || len(strings.TrimSpace(string(boot))) != 36 {
		return fail(ErrEvidence)
	}
	return &QueryProcessGuard{dir: f, domain: domain, boot: strings.TrimSpace(string(boot)), device: fmt.Sprint(stat.Dev), inode: fmt.Sprint(stat.Ino)}, nil
}

func (g *QueryProcessGuard) create(namespace, owner string) (*queryProcessLock, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.dir == nil || !validGuardOwner(owner) {
		return nil, ErrEvidence
	}
	fd, err := unix.Openat(int(g.dir.Fd()), owner+".guard", unix.O_CREAT|unix.O_EXCL|unix.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0600)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), owner+".guard")
	fail := func(e error) (*queryProcessLock, error) { f.Close(); return nil, e }
	if err = unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return fail(err)
	}
	var stat unix.Stat_t
	if err = unix.Fstat(fd, &stat); err != nil {
		return fail(err)
	}
	b := queryGuardBinding{Version: 1, Namespace: namespace, Domain: g.domain, Owner: owner, Boot: g.boot, DirectoryDevice: g.device, DirectoryInode: g.inode, Device: fmt.Sprint(stat.Dev), Inode: fmt.Sprint(stat.Ino)}
	wire, _ := json.Marshal(b)
	if _, err = f.Write(wire); err != nil {
		return fail(err)
	}
	if err = errors.Join(f.Sync(), g.dir.Sync()); err != nil {
		return fail(err)
	}
	return &queryProcessLock{file: f, directory: g, binding: b}, nil
}

func guardFileMatches(f *os.File, b queryGuardBinding) bool {
	var stat unix.Stat_t
	return unix.Fstat(int(f.Fd()), &stat) == nil && stat.Mode&unix.S_IFMT == unix.S_IFREG && stat.Mode&077 == 0 && stat.Uid == uint32(os.Geteuid()) && stat.Nlink == 1 && fmt.Sprint(stat.Dev) == b.Device && fmt.Sprint(stat.Ino) == b.Inode
}

// Never LOCK_UN: it would unlock the shared open-file description in a live
// child too. Close only drops this process's reference; the kernel retains the
// inherited lock until the last holder closes/exits.
func (g *QueryProcessGuard) recoverOwner(ctx context.Context, a *Admission, owner string, expected *queryGuardBinding) (busy, retired bool, err error) {
	if !validGuardOwner(owner) {
		return false, false, ErrEvidence
	}
	fd, err := unix.Openat(int(g.dir.Fd()), owner+".guard", unix.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if errors.Is(err, unix.ENOENT) && expected == nil {
		return false, false, nil
	}
	if err != nil {
		return false, false, errors.Join(ErrEvidence, err)
	}
	f := os.NewFile(uintptr(fd), owner+".guard")
	defer f.Close()
	if err = unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); errors.Is(err, unix.EWOULDBLOCK) {
		return true, false, nil
	} else if err != nil {
		return false, false, err
	}
	b, err := readQueryGuard(f)
	if err != nil {
		return false, false, err
	}
	if b.Namespace != a.namespace && expected == nil {
		return false, false, nil
	}
	if b.Owner != owner || b.Namespace != a.namespace || b.Domain != g.domain || b.Boot != g.boot || b.DirectoryDevice != g.device || b.DirectoryInode != g.inode || !guardFileMatches(f, b) || expected != nil && *expected != b {
		return false, false, ErrEvidence
	}
	if err = a.retireGuardedQueryOwner(ctx, owner, &b); err != nil {
		return false, false, err
	}
	if err = g.remove(b); err != nil {
		return false, false, err
	}
	return false, true, nil
}

func (g *QueryProcessGuard) remove(b queryGuardBinding) error {
	if g.dir == nil {
		return ErrEvidence
	}
	var stat unix.Stat_t
	err := unix.Fstatat(int(g.dir.Fd()), b.Owner+".guard", &stat, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return err
	}
	if !validGuardOwner(b.Owner) || fmt.Sprint(stat.Dev) != b.Device || fmt.Sprint(stat.Ino) != b.Inode || stat.Mode&unix.S_IFMT != unix.S_IFREG {
		return ErrEvidence
	}
	return unix.Unlinkat(int(g.dir.Fd()), b.Owner+".guard", 0)
}

func (g *QueryProcessGuard) nextGuardFiles(limit int) ([]string, error) {
	if g.scan == nil {
		fd, err := unix.Openat(int(g.dir.Fd()), ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
		if err != nil {
			return nil, err
		}
		g.scan = os.NewFile(uintptr(fd), "guard-scan")
	}
	entries, err := g.scan.ReadDir(limit)
	if errors.Is(err, io.EOF) {
		g.scan.Close()
		g.scan = nil
		err = nil
	}
	var out []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".guard") && validGuardOwner(strings.TrimSuffix(e.Name(), ".guard")) {
			out = append(out, strings.TrimSuffix(e.Name(), ".guard"))
		}
	}
	return out, err
}

// Retain exactly one inherited descriptor for this worker's whole process life,
// even if all its QueryReaders close or are collected. No exported unlock API.
var inheritedQueryGuard struct {
	sync.Mutex
	file    *os.File
	binding *queryGuardBinding
}

// The separately built compactor need not understand the guard: its inherited
// open descriptor retains the kernel lock through normal operation and crashes.
// No unlock is exposed, and both one-shot and reused launch paths call this.
func inheritMutationGuard(cmd *exec.Cmd) error {
	owner := os.Getenv(QueryProcessOwnerEnv)
	if os.Getenv(queryProcessGuardFDEnv) == "" {
		return nil
	}
	if _, err := adoptQueryGuard(owner); err != nil {
		return err
	}
	inheritedQueryGuard.Lock()
	defer inheritedQueryGuard.Unlock()
	if inheritedQueryGuard.file == nil || len(cmd.ExtraFiles) > 32 {
		return ErrEvidence
	}
	env := cmd.Environ()
	cmd.Env = nil
	for _, item := range env {
		if !strings.HasPrefix(item, queryProcessGuardFDEnv+"=") && !strings.HasPrefix(item, QueryProcessOwnerEnv+"=") {
			cmd.Env = append(cmd.Env, item)
		}
	}
	cmd.Env = append(cmd.Env, QueryProcessOwnerEnv+"="+owner, queryProcessGuardFDEnv+"="+strconv.Itoa(3+len(cmd.ExtraFiles)))
	cmd.ExtraFiles = append(cmd.ExtraFiles, inheritedQueryGuard.file)
	return nil
}

func adoptQueryGuard(owner string) (*queryGuardBinding, error) {
	value := os.Getenv(queryProcessGuardFDEnv)
	if value == "" {
		return nil, nil
	}
	inheritedQueryGuard.Lock()
	defer inheritedQueryGuard.Unlock()
	if inheritedQueryGuard.binding != nil {
		if inheritedQueryGuard.binding.Owner != owner {
			return nil, ErrEvidence
		}
		return inheritedQueryGuard.binding, nil
	}
	fd, err := strconv.Atoi(value)
	if err != nil || fd < 3 || fd > 35 {
		return nil, ErrEvidence
	}
	f := os.NewFile(uintptr(fd), "inherited-query-guard")
	if f == nil {
		return nil, ErrEvidence
	}
	fail := func(e error) (*queryGuardBinding, error) { f.Close(); return nil, e }
	if err = unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return fail(err)
	}
	b, err := readQueryGuard(f)
	if err != nil || b.Owner != owner || !guardFileMatches(f, b) {
		return fail(ErrEvidence)
	}
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil || b.Boot != strings.TrimSpace(string(boot)) {
		return fail(ErrEvidence)
	}
	inheritedQueryGuard.file, inheritedQueryGuard.binding = f, &b
	return &b, nil
}
