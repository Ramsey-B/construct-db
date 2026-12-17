package collectionapi

import (
	"go/parser"
	"go/token"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// Contract packages may use shared pure-domain packages, never a concrete lake
// adapter, driver, storage SDK or persistence layer. Tests themselves are omitted.
func TestSemanticDependencyBoundaries(t *testing.T) {
	allowed := map[string]bool{"jsonstorage/internal/jsonprofile": true, "jsonstorage/internal/queryspec": true, "jsonstorage/internal/schemacatalog": true}
	for _, dir := range []string{".", "../queryspec", "../schemacatalog", "../jsonprofile"} {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil || len(files) == 0 {
			t.Fatal(dir, err)
		}
		for _, name := range files {
			if strings.HasSuffix(name, "_test.go") {
				continue
			}
			f, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.ImportsOnly)
			if err != nil {
				t.Fatal(err)
			}
			for _, entry := range f.Imports {
				path, err := strconv.Unquote(entry.Path.Value)
				if err != nil {
					t.Fatal(err)
				}
				if path == "database/sql" || strings.Contains(path, "duckdb") || strings.Contains(path, "iceberg") || (strings.Contains(strings.Split(path, "/")[0], ".") && !allowed[path]) || (strings.HasPrefix(path, "jsonstorage/") && !allowed[path]) {
					t.Errorf("%s imports implementation dependency %s", name, path)
				}
			}
		}
	}
}
