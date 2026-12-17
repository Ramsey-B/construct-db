package records

import (
	"context"
	"os"
	"path/filepath"
)

type diskSample struct{ Available, Total uint64 }

// Only the catalog filesystem is checked. This is an admission watermark, not
// a reservation: other processes and an admitted operation can consume space.
func (s *Store) sampleDisk() (diskSample, error) {
	if s.diskProbe != nil {
		return s.diskProbe(s.catalogPath)
	}
	path := s.catalogPath
	if _, err := os.Stat(path); os.IsNotExist(err) {
		path = filepath.Dir(path)
	} else if err != nil {
		return diskSample{}, err
	}
	return filesystemSpace(path)
}

func (s *Store) checkDiskSpace(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.diskMinFreeBytes == 0 {
		return nil
	}
	sample, err := s.sampleDisk()
	if err != nil {
		return problem("disk_space_unavailable", "cannot measure catalog filesystem free space; mutation deferred")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if sample.Available < uint64(s.diskMinFreeBytes) {
		return problem("disk_pressure", "catalog filesystem is below LOCAL_DISK_MIN_FREE_BYTES; free disk space before retrying")
	}
	return nil
}

type DiskStatus struct {
	Applicable             bool    `json:"applicable"`
	Enabled                bool    `json:"enabled"`
	MinFreeBytes           int64   `json:"min_free_bytes"`
	AvailableBytes         *uint64 `json:"available_bytes"`
	TotalBytes             *uint64 `json:"total_bytes"`
	BelowMinimum           bool    `json:"below_minimum"`
	DatabaseFileBytes      *int64  `json:"database_file_bytes"`
	DatabaseAllocatedBytes *int64  `json:"database_allocated_bytes"`
	WALFileBytes           *int64  `json:"wal_file_bytes"`
	WALAllocatedBytes      *int64  `json:"wal_allocated_bytes"`
	SampleError            string  `json:"sample_error,omitempty"`
}

func (s *Store) diskStatus() DiskStatus {
	out := DiskStatus{Applicable: s.catalogPath != "" && s.catalogPath != ":memory:", Enabled: s.diskMinFreeBytes > 0, MinFreeBytes: s.diskMinFreeBytes}
	if !out.Applicable {
		return out
	}
	sample, err := s.sampleDisk()
	if err != nil {
		out.SampleError = "catalog filesystem space is unavailable"
	} else {
		out.AvailableBytes, out.TotalBytes = &sample.Available, &sample.Total
		out.BelowMinimum = out.Enabled && sample.Available < uint64(out.MinFreeBytes)
	}
	for _, f := range []struct {
		path            string
		size, allocated **int64
	}{
		{s.catalogPath, &out.DatabaseFileBytes, &out.DatabaseAllocatedBytes},
		{s.catalogPath + ".wal", &out.WALFileBytes, &out.WALAllocatedBytes},
	} {
		info, err := os.Stat(f.path)
		if os.IsNotExist(err) {
			zero := int64(0)
			*f.size = &zero
			*f.allocated = &zero
			continue
		}
		if err != nil || !info.Mode().IsRegular() {
			out.SampleError = "catalog file measurements are incomplete"
			continue
		}
		size := info.Size()
		*f.size = &size
		allocated, err := allocatedFileBytes(info)
		if err != nil {
			out.SampleError = "catalog allocated-byte measurements are unavailable"
			continue
		}
		*f.allocated = &allocated
	}
	return out
}
