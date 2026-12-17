package lakerecords

import (
	"bufio"
	"context"
	"errors"
	"os"
	"sort"
	"strings"
)

// Sort parents once, before fan-out to field and value buckets. Each sink
// receives ordered runs so Parquet record_id bounds can exclude row groups.
// Only IDs and offsets are retained. The scratch file is private to one
// protected group and never becomes publication evidence.
type fieldParentOffset struct {
	id              string
	start, revision int64
	proofLen, size  int
}

type fieldParentRun struct {
	file         *os.File
	out          *bufio.Writer
	index        []fieldParentOffset
	offset, keys int64
}

func (r *fieldParentRun) close() error {
	return errors.Join(r.file.Close(), os.Remove(r.file.Name()))
}

func (r *fieldParentRun) add(ctx context.Context, row fieldValueBulkRecord, emit func(fieldValueBulkRecord) error) error {
	// Bound scratch independently of compressed source sizes. An oversized
	// parent bypasses the run without changing extraction semantics.
	size := int64(len(row.Proof)) + int64(len(row.Raw))
	keys := int64(len(row.ID)) + 48
	if len(r.index) >= fieldValueGroupMaxRecords || r.keys+keys > 96<<20 || r.offset+size > 512<<20 {
		if err := r.flush(ctx, emit); err != nil {
			return err
		}
		if keys > 96<<20 || size > 512<<20 {
			return emit(row)
		}
	}
	if _, err := r.out.WriteString(row.Proof); err != nil {
		return err
	}
	if _, err := r.out.Write(row.Raw); err != nil {
		return err
	}
	r.index = append(r.index, fieldParentOffset{strings.Clone(row.ID), r.offset, row.Revision, len(row.Proof), int(size)})
	r.keys += keys
	r.offset += size
	return nil
}

func (r *fieldParentRun) flush(ctx context.Context, emit func(fieldValueBulkRecord) error) error {
	if len(r.index) == 0 {
		return nil
	}
	if err := r.out.Flush(); err != nil {
		return err
	}
	sort.Slice(r.index, func(i, j int) bool {
		a, b := r.index[i], r.index[j]
		if a.id == b.id {
			return a.start < b.start
		}
		return a.id < b.id
	})
	var buf []byte
	for _, item := range r.index {
		if err := ctx.Err(); err != nil {
			return err
		}
		if cap(buf) < item.size {
			buf = make([]byte, item.size)
		}
		buf = buf[:item.size]
		if _, err := r.file.ReadAt(buf, item.start); err != nil {
			return err
		}
		record := fieldValueBulkRecord{ID: item.id, Revision: item.revision, Proof: string(buf[:item.proofLen]), Raw: buf[item.proofLen:]}
		if hashString(string(record.Raw)) != record.Proof {
			return ErrEvidence
		}
		if err := emit(record); err != nil {
			return err
		}
	}
	clear(r.index)
	r.index = r.index[:0]
	r.keys, r.offset = 0, 0
	if err := r.file.Truncate(0); err != nil {
		return err
	}
	_, err := r.file.Seek(0, 0)
	return err
}
