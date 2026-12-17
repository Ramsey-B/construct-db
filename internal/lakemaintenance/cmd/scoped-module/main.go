// scoped-module creates a hash-locked local dependency copy, never modifying the
// module cache. The optional scopedcommit build is a local Iceberg experiment.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

func main() {
	out := flag.String("out", "", "new or existing generated build directory")
	flag.Parse()
	if *out == "" {
		panic("-out is required")
	}
	dir, err := filepath.Abs(*out)
	must(err)
	must(os.MkdirAll(dir, 0700))
	b, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "github.com/apache/iceberg-go").Output()
	must(err)
	source := strings.TrimSpace(string(b))
	root, err := os.MkdirTemp(dir, "iceberg-")
	must(err)
	must(os.CopyFS(root, os.DirFS(source)))
	patch := func(name, hash string, edits ...string) {
		path := filepath.Join(root, "table", name)
		b, err := os.ReadFile(path)
		must(err)
		sum := sha256.Sum256(b)
		if hex.EncodeToString(sum[:]) != hash {
			panic("upstream source hash changed: " + name)
		}
		s := string(b)
		for i := 0; i < len(edits); i += 2 {
			start, end := 0, len(s)
			if name == "transaction.go" && i > 0 {
				start = strings.Index(s, "func (t *Transaction) ReplaceDataFilesWithDataFiles(")
				if start < 0 {
					panic("missing replacement method")
				}
				if next := strings.Index(s[start+1:], "\nfunc "); next >= 0 {
					end = start + 1 + next
				}
			}
			part := s[start:end]
			if strings.Count(part, edits[i]) != 1 {
				panic("patch anchor not unique: " + name + ": " + edits[i])
			}
			s = s[:start] + strings.Replace(part, edits[i], edits[i+1], 1) + s[end:]
		}
		target := filepath.Join(root, "table", name)
		must(os.Chmod(target, 0600))
		must(os.WriteFile(target, []byte(s), 0600))
	}
	patch("rewrite_files.go", "821a2ef120f31ed4c9b88a2828ec86a756aacd7a635f2eb04ed585b0f7ccc6f0",
		"type RewriteFiles struct {", "type RewriteFiles struct {\n bucketScope *bucketRewriteScope",
		"opts := []WriteOption{withRewriteSemantics()}", "opts := []WriteOption{withRewriteSemantics()}\n if r.bucketScope != nil {\n if len(r.deleteFilesToRemove)+len(r.autoDeleteFilesToRemove)+len(r.deleteFilesToAdd) != 0 { return fmt.Errorf(\"scoped rewrite cannot change delete files\") }; opts = append(opts, func(c *dataFileCfg) { c.bucketScope = r.bucketScope })\n }")
	patch("transaction.go", "7ad7dca227b49abda54294e00342fad6cb19ff0b9540b2f405ec6ac7036ae50b",
		"type dataFileCfg struct {", "type dataFileCfg struct {\n bucketScope *bucketRewriteScope",
		"markedForDeletion := make([]iceberg.DataFile, 0, len(setToDelete))\n\tfor df, err := range s.dataFiles(fs, nil) {",
		"entries := s.dataFiles(fs, nil)\n var scopedManifests map[string]bool\n if cfg.bucketScope != nil {\n var err error\n scopedManifests, err = cfg.bucketScope.prepare(t, s, fs, filesToDelete, filesToAdd)\n if err != nil { return err }\n entries = scopedRewriteEntries(s, fs, scopedManifests)\n t.noReplay = true\n }\n markedForDeletion := make([]iceberg.DataFile, 0, len(setToDelete))\n for df, err := range entries {",
		"if _, ok := setToDelete[df.FilePath()]; ok {\n\t\t\tmarkedForDeletion = append(markedForDeletion, df)",
		"if _, ok := setToDelete[df.FilePath()]; ok {\n if cfg.bucketScope != nil && !cfg.bucketScope.matches(t.tbl.Spec(), df) { return errors.New(\"scoped rewrite actual removal belongs to another bucket/spec\") }\n markedForDeletion = append(markedForDeletion, df)",
		"updater := t.updateSnapshot(wfs, snapshotProps, op).mergeOverwrite(&commitUUID, nil)\n\tif cfg.rewriteSemantics {",
		"updater := t.updateSnapshot(wfs, snapshotProps, op).mergeOverwrite(&commitUUID, nil)\n if scopedManifests != nil { updater.producerImpl.(*overwriteFiles).scopedManifests = scopedManifests }\n if cfg.rewriteSemantics {")
	patch("snapshot_producers.go", "dc88c32ea027de9605d1dcdb9b8dcedcb5f8cfaecd21d41595456b1dbc2a677d",
		"type overwriteFiles struct {", "type overwriteFiles struct {\n scopedManifests map[string]bool",
		"for index, manifest := range manifestList {\n\t\tg.Go(func() error {\n\t\t\tscan, err := of.scanManifest(gctx, manifest)",
		"for index, manifest := range manifestList {\n if of.scopedManifests != nil && !of.scopedManifests[manifest.FilePath()] { manifestResults[index] = []iceberg.ManifestFile{manifest}; continue }\n g.Go(func() error {\n scan, err := of.scanManifest(gctx, manifest)")
	b, err = os.ReadFile("upstream/bucket_rewrite.go.txt")
	must(err)
	target := filepath.Join(root, "table", "bucket_rewrite.go")
	must(os.WriteFile(target, b, 0600))
	for _, name := range []string{"go.mod", "go.sum"} {
		b, err = os.ReadFile(name)
		must(err)
		must(os.WriteFile(filepath.Join(dir, name), b, 0600))
	}
	mod := filepath.Join(dir, "go.mod")
	b, err = exec.Command("go", "mod", "edit", "-modfile", mod, "-replace", "github.com/apache/iceberg-go="+root).CombinedOutput()
	if err != nil {
		panic(string(b))
	}
	fmt.Println(mod)
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
