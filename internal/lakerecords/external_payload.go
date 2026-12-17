package lakerecords

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash"
	"io"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"jsonstorage/internal/jsonprofile"
)

// The versioned Iceberg column carries the external byte length. content_hash
// continues to carry the SHA-256 of the original JSON for either representation.
// A live external row has NULL raw_bytes, so legacy raw readers fail closed.
func externalPayloadLengthColumn(enabled bool) string {
	if enabled {
		return "external_payload_bytes_v1"
	}
	return "NULL::BIGINT"
}

type externalPayload struct {
	size   int64
	digest [sha256.Size]byte
}

func externalPayloadReference(size int64, digest string) (externalPayload, error) {
	payload := externalPayload{size: size}
	if !payload.valid() || len(digest) != hex.EncodedLen(len(payload.digest)) {
		return externalPayload{}, ErrEvidence
	}
	if _, err := hex.Decode(payload.digest[:], []byte(digest)); err != nil || payload.hexDigest() != digest {
		return externalPayload{}, ErrEvidence
	}
	return payload, nil
}

func (p externalPayload) valid() bool { return p.size > jsonprofile.MaxRecordBytes }

func (p externalPayload) hexDigest() string { return hex.EncodeToString(p.digest[:]) }

type preparedExternalPayload struct {
	tableUUID string
	objectKey string
	payload   externalPayload
	profile   jsonprofile.Summary
}

func (m Mutation) payload() externalPayload {
	if m.external == nil {
		return externalPayload{}
	}
	return m.external.payload
}

func (m Mutation) contentDigest() string {
	if m.external != nil {
		return m.external.payload.hexDigest()
	}
	digest := sha256.Sum256(m.Raw)
	return hex.EncodeToString(digest[:])
}

type externalPayloadReader interface {
	GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)
}

// These keys belong to a single operation on a single physical table. Exclude
// the digest so a retry with different bytes cannot mint a second object for
// the same revision and operation. Treat identifiers as opaque data, never as
// path components supplied by a caller.
func externalPayloadKey(tableUUID string, key jsonprofile.RecordKey, revision int64, operation string) string {
	identity, _ := json.Marshal([]any{tableUUID, key.TenantID, key.CollectionID, key.RecordID, revision, operation})
	digest := sha256.Sum256(identity)
	return "record-payloads/v1/" + hex.EncodeToString(digest[:]) + ".json"
}

// prepareExternalMutation is the storage-side preparation boundary for an
// owned, seekable upload. This private path is exercised before enabling live
// admission. Published references can only name a completely verified object.
func (s *Store) prepareExternalMutation(ctx context.Context, m Mutation, source io.ReaderAt, size int64) (Mutation, error) {
	payload := externalPayload{size: size}
	if s.externalPayloads == nil || s.projectionPublisher == nil || s.load == nil || m.Delete || m.Raw != nil ||
		m.external != nil || source == nil || !payload.valid() {
		return Mutation{}, ErrEvidence
	}
	if err := validateMutationIdentity(m); err != nil {
		return Mutation{}, err
	}
	physical, _ := tableName(m.Key.Collection)
	table, err := s.load(ctx, physical)
	if err != nil {
		return Mutation{}, err
	}
	if !validSnapshot(table) {
		return Mutation{}, ErrEvidence
	}
	h := sha256.New()
	section := io.NewSectionReader(source, 0, size)
	if err = jsonprofile.ValidateReader(ctx, io.TeeReader(section, h)); err != nil {
		return Mutation{}, err
	}
	if cursor, err := section.Seek(0, io.SeekCurrent); err != nil || cursor != size {
		return Mutation{}, ErrEvidence
	}
	h.Sum(payload.digest[:0])
	key := externalPayloadKey(table.TableUUID, m.Key, m.ExpectedRevision+1, m.OperationID)
	if err = s.projectionPublisher.publishVerifiedBytes(ctx, key, source, size, payload.digest[:]); err != nil {
		return Mutation{}, err
	}
	profiler, err := jsonprofile.New(recordProfileSource(m), s.limits)
	if err != nil {
		return Mutation{}, err
	}
	err = s.withExternalBody(ctx, key, payload, func(body io.Reader) error {
		if observeErr := profiler.ObserveReader(ctx, body); observeErr != nil && !errors.Is(observeErr, jsonprofile.ErrIncomplete) {
			return observeErr
		}
		// Incomplete structural evidence can stop the parser early. Keep that
		// evidence incomplete while still verifying every stored byte.
		_, readErr := io.Copy(io.Discard, body)
		return readErr
	})
	if err != nil {
		return Mutation{}, err
	}
	m.external = &preparedExternalPayload{tableUUID: table.TableUUID, objectKey: key, payload: payload, profile: profiler.Summary()}
	return m, nil
}

func (s *Store) withExternalBody(ctx context.Context, key string, payload externalPayload, visit func(io.Reader) error) (resultErr error) {
	if s.externalPayloads == nil || s.projectionPublisher == nil || !payload.valid() {
		return ErrEvidence
	}
	out, err := s.externalPayloads.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.projectionPublisher.bucket, Key: &key})
	if err != nil {
		return err
	}
	if out == nil || out.Body == nil {
		return ErrEvidence
	}
	defer func() { resultErr = errors.Join(resultErr, out.Body.Close()) }()
	if aws.ToInt64(out.ContentLength) != payload.size || out.Metadata[projectionDigestKey] != payload.hexDigest() {
		return ErrEvidence
	}
	reader := &verifiedExternalBody{body: out.Body, want: payload, remaining: payload.size, hash: sha256.New()}
	if err := visit(reader); err != nil {
		return err
	}
	if reader.terminal != io.EOF {
		return errors.Join(ErrEvidence, reader.terminal)
	}
	return nil
}

// Before yielding the final bytes, check the length, original digest and EOF.
// A short, changed or oversized object cannot complete a successful copy or
// an atomic preparation job. A failing transfer may already have sent a prefix.
type verifiedExternalBody struct {
	body      io.Reader
	want      externalPayload
	remaining int64
	hash      hash.Hash
	terminal  error
}

func (r *verifiedExternalBody) Read(b []byte) (int, error) {
	if r.terminal != nil {
		return 0, r.terminal
	}
	if len(b) == 0 {
		return 0, nil
	}
	n, err := io.ReadFull(r.body, b[:min(int64(len(b)), r.remaining)])
	if err != nil {
		r.terminal = errors.Join(ErrEvidence, err)
		return 0, r.terminal
	}
	_, _ = r.hash.Write(b[:n])
	r.remaining -= int64(n)
	if r.remaining != 0 {
		return n, nil
	}
	var extra [1]byte
	_, err = io.ReadFull(r.body, extra[:])
	var actual [sha256.Size]byte
	r.hash.Sum(actual[:0])
	if err != io.EOF || actual != r.want.digest {
		r.terminal = ErrEvidence
		if err != io.EOF {
			r.terminal = errors.Join(r.terminal, err)
		}
		return 0, r.terminal
	}
	r.terminal = io.EOF
	return n, io.EOF
}
