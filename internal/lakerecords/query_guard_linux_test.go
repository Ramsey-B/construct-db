//go:build linux

package lakerecords

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestCountGenerationGuardedRecovery(t *testing.T) {
	ctx, a, _ := countRetirementFixture(t)
	var err error
	dir := t.TempDir()
	if err = os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	g, err := OpenQueryProcessGuard(dir, "generation_test")
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	owner, err := protectionToken()
	if err != nil {
		t.Fatal(err)
	}
	lock, err := g.create(a.namespace, owner)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.finish(false)
	if err = a.createGuardedQueryOwner(ctx, owner, &lock.binding); err != nil {
		t.Fatal(err)
	}
	// Historical ownership is retained after writer removal. Seed its persisted
	// shape directly; never resurrect the generation execution machinery.
	if _, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.count_summary_generation_uses(namespace,generation,token,owner) VALUES($1,'historical','retained-use',$2)`, a.namespace, owner); err != nil {
		t.Fatal(err)
	}
	if err = a.retireQueryOwner(ctx, owner); !errors.Is(err, ErrEvidence) {
		t.Fatal("unguarded retirement", err)
	}
	if busy, retired, e := g.recoverOwner(ctx, a, owner, &lock.binding); e != nil || !busy || retired {
		t.Fatal("live guard", busy, retired, e)
	}
	// No external IO was started in this fixture. Releasing the original lock
	// models verified process exit; age or coordinator replacement never does.
	if err = lock.finish(false); err != nil {
		t.Fatal(err)
	}
	if busy, retired, e := g.recoverOwner(ctx, a, owner, &lock.binding); e != nil || busy || !retired {
		t.Fatal("dead guard", busy, retired, e)
	}
	var remaining int
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.count_summary_generation_uses WHERE namespace=$1 AND owner=$2`, a.namespace, owner).Scan(&remaining); err != nil || remaining != 0 {
		t.Fatal("proven process exit did not retire historical uses", remaining, err)
	}
}

func TestQueryGuardLocalIdentity(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	g, err := OpenQueryProcessGuard(dir, "node")
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	id, err := protectionToken()
	if err != nil {
		t.Fatal(err)
	}
	lock, err := g.create("namespace", id)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.finish(false)
	a := &Admission{namespace: "namespace"} // No SQL may be reached in refusals.
	busy, retired, err := g.recoverOwner(context.Background(), a, id, &lock.binding)
	if !busy || retired || err != nil {
		t.Fatal(busy, retired, err)
	}
	if err = lock.finish(false); err != nil {
		t.Fatal(err)
	}
	boot := g.boot
	g.boot = "another-kernel"
	if _, _, err = g.recoverOwner(context.Background(), a, id, &lock.binding); !errors.Is(err, ErrEvidence) {
		t.Fatal("kernel mismatch accepted", err)
	}
	g.boot = boot
	otherDir := t.TempDir()
	if err = os.Chmod(otherDir, 0700); err != nil {
		t.Fatal(err)
	}
	copyGuard, err := OpenQueryProcessGuard(otherDir, "node")
	if err != nil {
		t.Fatal(err)
	}
	defer copyGuard.Close()
	wire, err := os.ReadFile(filepath.Join(dir, id+".guard"))
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(otherDir, id+".guard"), wire, 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err = copyGuard.recoverOwner(context.Background(), a, id, &lock.binding); !errors.Is(err, ErrEvidence) {
		t.Fatal("directory copy accepted", err)
	}
	if err = os.Symlink(dir, filepath.Join(otherDir, "alias")); err != nil {
		t.Fatal(err)
	}
	if opened, e := OpenQueryProcessGuard(filepath.Join(otherDir, "alias"), "node"); e == nil {
		opened.Close()
		t.Fatal("symlink directory accepted")
	}
	if err = os.Chmod(otherDir, 0755); err != nil {
		t.Fatal(err)
	}
	if opened, e := OpenQueryProcessGuard(otherDir, "node"); e == nil {
		opened.Close()
		t.Fatal("nonprivate directory accepted")
	}
}

func TestQueryGuardDirectoryCursor(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	g, err := OpenQueryProcessGuard(dir, "node")
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	want := map[string]bool{}
	for i := 0; i < 40; i++ {
		id, e := protectionToken()
		if e != nil {
			t.Fatal(e)
		}
		lock, e := g.create("namespace", id)
		if e != nil {
			t.Fatal(e)
		}
		defer lock.finish(false)
		want[id] = true
	}
	seen := map[string]bool{}
	for i := 0; i < 15; i++ {
		names, e := g.nextGuardFiles(3)
		if e != nil || len(names) > 3 {
			t.Fatal(names, e)
		}
		for _, name := range names {
			if !want[name] {
				t.Fatal("foreign name", name)
			}
			seen[name] = true
		}
	}
	if len(seen) != 40 {
		t.Fatal("bounded scanner starved later entries", len(seen))
	}
	if err = g.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = g.create("namespace", "000000000000000000000000000000000000000000000000"); !errors.Is(err, ErrEvidence) {
		t.Fatal("closed directory reused", err)
	}
}
