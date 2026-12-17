package fileplane

import (
	"encoding/json"
	"fmt"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestCollectionDirectoryPrunesBeforeMemberLimit(t *testing.T) {
	// 256 nonempty left member routes, with only one possible match. Unknown
	// right-side evidence must not inherit the left-side predicate.
	for _, unknown := range []bool{false, true} {
		d := &CollectionDirectory{Left: "left", Right: "right", RootRecords: [2]int64{256, 1}}
		read := func(col string, prefixes []string) ([]directoryNode, error) {
			var nodes []directoryNode
			for _, prefix := range prefixes {
				if col == "right" {
					nodes = append(nodes, directoryNode{Prefix: prefix, Slice: "right", Records: 1, Ranges: map[string]jsonprofile.StringRange{"field": {Strings: 1, Lower: "z", Upper: "z"}}})
					continue
				}
				n := directoryNode{Prefix: prefix, Records: 1, Ranges: map[string]jsonprofile.StringRange{"field": {Strings: 1, Lower: "z", Upper: "z"}}}
				if len(prefix) == 0 {
					n.Records = 256
				} else if len(prefix) == 1 {
					n.Records = 16
				} else {
					n.Slice = "left-" + prefix
				}
				if prefix == "" || prefix == "0" || prefix == "00" {
					n.Ranges["field"] = jsonprofile.StringRange{Strings: n.Records, Lower: "a", Upper: "z"}
				}
				if unknown {
					n.Ranges = nil
				}
				nodes = append(nodes, n)
			}
			return nodes, nil
		}
		err := walkCollectionDirectory(d, read, CollectionPredicate{"field", "a"})
		if unknown {
			if err == nil {
				t.Fatal("unknown admitted over budget")
			}
			continue
		}
		if err != nil || d.Probes != 34 || d.PrunedNodes != 30 || len(d.Slices) != 2 || d.Slices[0] != "left-00" || d.Slices[1] != "right" {
			t.Fatal(d, err)
		}
	}
}

func TestDirectoryRangesDoNotInferArrayCorrelation(t *testing.T) {
	d, nodes, read := directoryFixture(1)
	for key, n := range nodes {
		n.Ranges = map[string]jsonprofile.StringRange{"name": {Strings: 2, Lower: "A", Upper: "Z"}, "version": {Strings: 2, Lower: "1", Upper: "9"}}
		nodes[key] = n
	}
	if err := walkCollectionDirectory(d, read, CollectionPredicate{"name", "A"}, CollectionPredicate{"version", "9"}); err != nil || d.PrunedNodes != 0 {
		t.Fatal("independent ranges falsely proved tuple absence", d, err)
	}
}

func FuzzDirectoryRangesNoMissingMatches(f *testing.F) {
	f.Add([]byte{0, 'a', 1, 'z', 16, 'a'}, "a")
	f.Add([]byte{0, 0, 255, 255, 64, 0}, "")
	f.Fuzz(func(t *testing.T, data []byte, target string) {
		if len(data) < 2 || len(data) > 256 || len(target) > 64 {
			t.Skip()
		}
		d := &CollectionDirectory{Left: "left", Right: "right", RootRecords: [2]int64{int64(len(data) / 2), 1}}
		nodes := map[string]directoryNode{}
		matches := map[string]bool{"right": true}
		for i := 0; i+1 < len(data); i += 2 {
			prefix := fmt.Sprintf("%02x", data[i])
			value := string(rune(data[i+1]))
			if value == target {
				matches["left-"+prefix] = true
			}
			for depth := 0; depth <= 2; depth++ {
				key := prefix[:depth]
				n := nodes[key]
				n.Prefix = key
				if n.Ranges == nil {
					n.Ranges = map[string]jsonprofile.StringRange{}
				}
				r := n.Ranges["field"]
				if r.Strings == 0 || value < r.Lower {
					r.Lower = value
				}
				if r.Strings == 0 || value > r.Upper {
					r.Upper = value
				}
				r.Strings++
				n.Ranges["field"] = r
				n.Records++
				if depth == 2 {
					n.Slice = "left-" + prefix
				}
				nodes[key] = n
			}
		}
		read := func(col string, prefixes []string) ([]directoryNode, error) {
			if col == "right" {
				return []directoryNode{{Records: 1, Slice: "right"}}, nil
			}
			var out []directoryNode
			for _, prefix := range prefixes {
				if n, ok := nodes[prefix]; ok {
					// Periodically remove complete bounds: unknown must retain data.
					if len(prefix) > 0 && data[0]&1 != 0 {
						n.Ranges = nil
					}
					out = append(out, n)
				}
			}
			return out, nil
		}
		if walkCollectionDirectory(d, read, CollectionPredicate{"field", target}) != nil {
			return
		}
		selected := map[string]bool{}
		for _, s := range d.Slices {
			selected[s] = true
		}
		for s := range matches {
			if !selected[s] {
				t.Fatal("matching member omitted", s, d)
			}
		}
	})
}

func directoryFixture(depth int) (*CollectionDirectory, map[string]directoryNode, directoryRead) {
	d := &CollectionDirectory{Version: "collection-directory-v1", View: "view", Tenant: "a", Left: "left", Right: "right", RouteVersion: 1, RootRecords: [2]int64{1, 1}}
	nodes := map[string]directoryNode{}
	for _, col := range []string{d.Left, d.Right} {
		prefix := ""
		for i := 0; i <= depth; i++ {
			n := directoryNode{Prefix: prefix, Records: 1}
			if i == depth {
				n.Slice = "selected"
			}
			nodes[col+"/"+prefix] = n
			prefix += "0"
		}
	}
	read := func(col string, prefixes []string) ([]directoryNode, error) {
		var found []directoryNode
		for _, p := range prefixes {
			if n, ok := nodes[col+"/"+p]; ok {
				found = append(found, n)
			}
		}
		return found, nil
	}
	return d, nodes, read
}

func TestCollectionDirectoryGrowth(t *testing.T) {
	for _, depth := range []int{1, 2, 3} {
		t.Run(fmt.Sprint(depth), func(t *testing.T) {
			d, nodes, read := directoryFixture(depth)
			// Unrelated collections cannot affect keyed traversal of either scope.
			for i := 0; i < 10000; i++ {
				nodes[fmt.Sprintf("unrelated-%d/", i)] = directoryNode{Records: 1, Slice: "unrelated"}
			}
			if err := walkCollectionDirectory(d, read); err != nil {
				t.Fatal(err)
			}
			if len(d.Slices) != 1 || d.Slices[0] != "selected" || d.Probes != 2+32*depth || d.Nodes != 2*(depth+1) {
				t.Fatal("unbounded or incorrect walk", d)
			}
			b, _ := json.Marshal(d)
			if verifyCollectionDirectory(b, d) != nil {
				t.Fatal("valid pin refused")
			}
			d.Slices[0] = "other"
			if verifyCollectionDirectory(b, d) == nil {
				t.Fatal("changed slice proof accepted")
			}
			if verifyCollectionDirectory(nil, d) == nil {
				t.Fatal("missing proof accepted")
			}
		})
	}
}

func TestCollectionDirectoryRefusals(t *testing.T) {
	for _, kind := range []string{"root-missing", "child-missing", "count-mismatch", "coverage-mismatch", "duplicate", "foreign", "probe-budget"} {
		t.Run(kind, func(t *testing.T) {
			d, nodes, read := directoryFixture(2)
			switch kind {
			case "coverage-mismatch":
				d.RootRecords[0]++
			case "root-missing":
				delete(nodes, "left/")
			case "child-missing":
				delete(nodes, "left/00")
			case "count-mismatch":
				n := nodes["left/0"]
				n.Records++
				nodes["left/0"] = n
			case "duplicate":
				original := read
				read = func(c string, p []string) ([]directoryNode, error) {
					ns, e := original(c, p)
					if len(ns) > 0 {
						ns = append(ns, ns[0])
					}
					return ns, e
				}
			case "foreign":
				read = func(string, []string) ([]directoryNode, error) {
					return []directoryNode{{Prefix: "foreign", Records: 1}}, nil
				}
			case "probe-budget":
				d, _, read = directoryFixture(64)
			}
			if walkCollectionDirectory(d, read) == nil {
				t.Fatal("unsafe directory accepted")
			}
		})
	}
	d, _, _ := directoryFixture(1)
	d.RootRecords = [2]int64{16, 16}
	read := func(col string, prefixes []string) ([]directoryNode, error) {
		if len(prefixes) == 1 && prefixes[0] == "" {
			return []directoryNode{{Records: 16}}, nil
		}
		var nodes []directoryNode
		for _, p := range prefixes {
			nodes = append(nodes, directoryNode{Prefix: p, Slice: col + p, Records: 1})
		}
		return nodes, nil
	}
	if walkCollectionDirectory(d, read) == nil {
		t.Fatal("selected slice budget raised")
	}
}

func FuzzCollectionDirectoryNoMissingMembers(f *testing.F) {
	f.Add([]byte{0, 0, 1, 2})
	f.Add([]byte{0, 16, 32, 48, 64, 80, 96, 112, 128, 144, 160, 176, 192, 208, 224, 240})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 2 || len(data) > 64 {
			t.Skip()
		}
		d := &CollectionDirectory{Left: "left", Right: "right"}
		nodes := map[string]directoryNode{}
		expected := map[string]bool{}
		for i, v := range data {
			col := []string{d.Left, d.Right}[i%2]
			d.RootRecords[i%2]++
			prefix := fmt.Sprintf("%02x", v)
			for depth := 0; depth <= 2; depth++ {
				key := col + "/" + prefix[:depth]
				n := nodes[key]
				n.Prefix = prefix[:depth]
				n.Records++
				if depth == 2 {
					n.Slice = "slice-" + prefix
					expected[n.Slice] = true
				}
				nodes[key] = n
			}
		}
		read := func(col string, prefixes []string) ([]directoryNode, error) {
			var out []directoryNode
			for _, p := range prefixes {
				if n, ok := nodes[col+"/"+p]; ok {
					out = append(out, n)
				}
			}
			return out, nil
		}
		if err := walkCollectionDirectory(d, read); err != nil {
			return
		} // Budget refusals are safe.
		if len(d.Slices) != len(expected) {
			t.Fatal("member omitted or added")
		}
		for _, s := range d.Slices {
			if !expected[s] {
				t.Fatal("foreign slice selected")
			}
		}
	})
}
