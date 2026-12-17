package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

const metadataTestArtifact = "s3://bucket/table/jsonstorage-projection-artifacts/typed-projection-artifact-v2/1-0123456789abcdef-0123456789abcdef.parquet"

func TestProjectionNativeLocation(t *testing.T) {
	for _, artifact := range []string{metadataTestArtifact, strings.Replace(metadataTestArtifact, "/table/", "/namespace/table/", 1)} {
		location, err := projectionNativeLocation(artifact)
		if err != nil {
			t.Fatal(err)
		}
		rawRoot := strings.Split(artifact, "/jsonstorage-projection-artifacts/")[0]
		if strings.HasPrefix(location, rawRoot+"/") || strings.HasPrefix(rawRoot, location+"/") || !strings.Contains(location, "/constructdb-prepared-") {
			t.Fatal("overlapping native table root", location)
		}
		other, err := projectionNativeLocation(strings.Replace(artifact, "1-0123456789abcdef", "2-0123456789abcdef", 1))
		if err != nil || other == location {
			t.Fatal("different immutable roots share native location", other, err)
		}
	}
}

func TestProjectionOwnedNativeMetadata(t *testing.T) {
	s := projectionRegistration{Artifact: projectionArtifact{Location: metadataTestArtifact}, Origin: "test", Table: "prepared_test", UUID: "00000000-0000-0000-0000-000000000001", MetadataOwned: true}
	location, err := projectionNativeLocation(s.Artifact.Location)
	if err != nil {
		t.Fatal(err)
	}
	valid := TableSnapshot{TableUUID: s.UUID, SnapshotID: 1, MetadataLocation: location + "/metadata/v1.metadata.json", registrationLocation: location, registrationMarker: s.marker()}
	snapshot := valid
	p := &TrinoProjectionRegistrar{remote: &TrinoQueryReader{origin: s.Origin, reader: &QueryReader{admission: &Admission{store: &Store{prefix: "lake.test"}}, load: func(context.Context, string) (TableSnapshot, error) { return snapshot, nil }}}}
	if _, exists, err := p.loadOwned(context.Background(), s); err != nil || !exists {
		t.Fatal(exists, err)
	}
	for _, mutate := range []func(*TableSnapshot){
		func(v *TableSnapshot) { v.registrationLocation = "s3://bucket/raw" },
		func(v *TableSnapshot) { v.MetadataLocation = location + "/metadata/../metadata/v1.metadata.json" },
		func(v *TableSnapshot) { v.MetadataLocation = location + "/metadata/nested/metadata/v1.metadata.json" },
		func(v *TableSnapshot) { v.MetadataLocation = location + "/data/v1.metadata.json" },
		func(v *TableSnapshot) { v.MetadataLocation = location + "/metadata/%76%31.metadata.json" },
		func(v *TableSnapshot) { v.MetadataLocation = "s3://other/table/metadata/v1.metadata.json" },
	} {
		snapshot = valid
		mutate(&snapshot)
		if _, _, err := p.loadOwned(context.Background(), s); !errors.Is(err, ErrEvidence) {
			t.Fatal("invalid owned metadata accepted", snapshot.MetadataLocation, err)
		}
	}
}

type metadataObjectsStub struct {
	versions       []types.ObjectVersion
	markers        []types.DeleteMarkerEntry
	pages, deletes []int
	malformed      string
	deleteErr      error
	partial        bool
	unchanged      bool
}

func (s *metadataObjectsStub) ListObjectVersions(_ context.Context, in *s3.ListObjectVersionsInput, _ ...func(*s3.Options)) (*s3.ListObjectVersionsOutput, error) {
	if aws.ToString(in.Bucket) != "bucket" || aws.ToString(in.Prefix) != "constructdb-prepared-"+hashString(metadataTestArtifact)+"/metadata/" || in.KeyMarker != nil || in.VersionIdMarker != nil {
		return nil, ErrEvidence
	}
	n := int(aws.ToInt32(in.MaxKeys))
	s.pages = append(s.pages, n)
	p := &s3.ListObjectVersionsOutput{}
	for _, v := range s.versions {
		if len(p.Versions) == n {
			break
		}
		p.Versions = append(p.Versions, v)
	}
	for _, m := range s.markers {
		if len(p.Versions)+len(p.DeleteMarkers) == n {
			break
		}
		p.DeleteMarkers = append(p.DeleteMarkers, m)
	}
	p.IsTruncated = aws.Bool(len(s.versions)+len(s.markers) > n)
	if s.malformed != "" {
		p.Versions = append(p.Versions, types.ObjectVersion{Key: aws.String(s.malformed), VersionId: aws.String("null")})
	}
	return p, nil
}

func (s *metadataObjectsStub) DeleteObjects(_ context.Context, in *s3.DeleteObjectsInput, _ ...func(*s3.Options)) (*s3.DeleteObjectsOutput, error) {
	s.deletes = append(s.deletes, len(in.Delete.Objects))
	if !s.unchanged {
		for _, d := range in.Delete.Objects {
			for i := 0; i < len(s.versions); i++ {
				v := s.versions[i]
				if aws.ToString(v.Key) == aws.ToString(d.Key) && aws.ToString(v.VersionId) == aws.ToString(d.VersionId) {
					s.versions = append(s.versions[:i], s.versions[i+1:]...)
					break
				}
			}
			for i := 0; i < len(s.markers); i++ {
				m := s.markers[i]
				if aws.ToString(m.Key) == aws.ToString(d.Key) && aws.ToString(m.VersionId) == aws.ToString(d.VersionId) {
					s.markers = append(s.markers[:i], s.markers[i+1:]...)
					break
				}
			}
		}
	}
	if s.partial {
		return &s3.DeleteObjectsOutput{Errors: []types.Error{{Code: aws.String("AccessDenied")}}}, nil
	}
	return &s3.DeleteObjectsOutput{}, s.deleteErr
}

func TestProjectionMetadataCleanup(t *testing.T) {
	prefix := "constructdb-prepared-" + hashString(metadataTestArtifact) + "/metadata/"
	newStub := func() *metadataObjectsStub {
		return &metadataObjectsStub{versions: []types.ObjectVersion{{Key: aws.String(prefix + "v1.metadata.json"), VersionId: aws.String("null")}}}
	}
	t.Run("bounded versions and markers", func(t *testing.T) {
		s := newStub()
		for i := 0; i < 128; i++ {
			s.versions = append(s.versions, types.ObjectVersion{Key: aws.String(prefix + "v1.metadata.json"), VersionId: aws.String(fmt.Sprint(i))})
		}
		s.markers = []types.DeleteMarkerEntry{{Key: aws.String(prefix + "v1.metadata.json"), VersionId: aws.String("marker")}}
		clean, _ := NewProjectionMetadataCleaner(s, "bucket")
		if done, err := clean(context.Background(), metadataTestArtifact); err != nil || done {
			t.Fatal(done, err)
		}
		if done, err := clean(context.Background(), metadataTestArtifact); err != nil || !done {
			t.Fatal(done, err)
		}
		if fmt.Sprint(s.pages) != "[128 1 128 1]" || fmt.Sprint(s.deletes) != "[128 2]" {
			t.Fatal(s.pages, s.deletes)
		}
	})
	for _, key := range []string{"table/raw.parquet", prefix + "../data/p.parquet", prefix + "nested/file", prefix + "sibling/../file"} {
		t.Run("reject "+key, func(t *testing.T) {
			s := newStub()
			s.malformed = key
			clean, _ := NewProjectionMetadataCleaner(s, "bucket")
			if _, err := clean(context.Background(), metadataTestArtifact); !errors.Is(err, ErrEvidence) || len(s.deletes) != 0 {
				t.Fatal(err, s.deletes)
			}
		})
	}
	t.Run("invalid targets before IO", func(t *testing.T) {
		s := newStub()
		clean, _ := NewProjectionMetadataCleaner(s, "bucket")
		for _, location := range []string{"s3://bucket/", metadataTestArtifact + ".iceberg/metadata/", strings.Replace(metadataTestArtifact, "s3://bucket/", "s3://other/", 1)} {
			if _, err := clean(context.Background(), location); !errors.Is(err, ErrEvidence) {
				t.Fatal(location, err)
			}
		}
		if len(s.pages) != 0 || len(s.deletes) != 0 {
			t.Fatal(s.pages, s.deletes)
		}
	})
	t.Run("lost reply and retry", func(t *testing.T) {
		s := newStub()
		s.deleteErr = errors.New("lost delete reply")
		clean, _ := NewProjectionMetadataCleaner(s, "bucket")
		if done, err := clean(context.Background(), metadataTestArtifact); done || err == nil {
			t.Fatal(done, err)
		}
		s.deleteErr = nil
		if done, err := clean(context.Background(), metadataTestArtifact); !done || err != nil {
			t.Fatal(done, err)
		}
	})
	t.Run("partial delete errors", func(t *testing.T) {
		s := newStub()
		s.partial = true
		clean, _ := NewProjectionMetadataCleaner(s, "bucket")
		if done, err := clean(context.Background(), metadataTestArtifact); done || !errors.Is(err, ErrEvidence) {
			t.Fatal(done, err)
		}
	})
	t.Run("successful response is not absence", func(t *testing.T) {
		s := newStub()
		s.unchanged = true
		clean, _ := NewProjectionMetadataCleaner(s, "bucket")
		if done, err := clean(context.Background(), metadataTestArtifact); done || err != nil {
			t.Fatal(done, err)
		}
	})
}
