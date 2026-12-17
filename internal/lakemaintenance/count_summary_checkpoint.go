package lakemaintenance

import (
	"archive/tar"
	"context"
	"errors"
	"io"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

// CountSummaryCheckpointRequest is an internal worker transport, not a public
// import API or a query-storage protocol. A single committed tar object holds
// exactly the three files of a V1 completed collection unit. Parquet remains the
// data contract; the archive is only a restart checkpoint.
type CountSummaryCheckpointRequest struct {
	Action, Prefix, Key, Directory string
}

type CountSummaryCheckpointResult struct {
	Key   string
	Found bool
}

var countSummaryCheckpointFiles = []string{"manifest.json", "values.parquet", "fields.parquet"}

func countSummaryCheckpointLocation(q CountSummaryCheckpointRequest) (bucket, key string, err error) {
	u, err := url.Parse(q.Prefix)
	if err != nil || u.Scheme != "s3" || u.Host == "" || u.User != nil || u.RawQuery != "" ||
		u.Fragment != "" || u.RawPath != "" || u.ForceQuery || u.String() != q.Prefix ||
		path.Clean(u.Path) != u.Path || !strings.HasSuffix(u.Path, "/jsonstorage-count-checkpoints/v1") ||
		strings.ContainsAny(u.Path+u.Host, "\\\x00\r\n") || strings.Contains(u.Host, ":") ||
		len(q.Key) != 64 || strings.Trim(q.Key, "0123456789abcdef") != "" ||
		!filepath.IsAbs(q.Directory) || filepath.Clean(q.Directory) != q.Directory ||
		(q.Action != "save" && q.Action != "restore") {
		return "", "", errors.New("invalid count-summary checkpoint request")
	}
	return u.Host, strings.TrimPrefix(u.Path, "/") + "/" + q.Key + ".tar", nil
}

func checkpointErrorCode(err error, codes ...string) bool {
	var api smithy.APIError
	if !errors.As(err, &api) {
		return false
	}
	for _, code := range codes {
		if api.ErrorCode() == code {
			return true
		}
	}
	return false
}

// TransferCountSummaryCheckpoint streams through the existing role/static-key
// credential boundary. Conditional object creation makes retries first-writer
// wins. Multipart completion is the visibility boundary: partial uploads cannot
// be restored. A lost success reply is recovered through the same immutable key.
func TransferCountSummaryCheckpoint(ctx context.Context, c Config, q CountSummaryCheckpointRequest) (CountSummaryCheckpointResult, error) {
	result := CountSummaryCheckpointResult{Key: q.Key}
	bucket, key, err := countSummaryCheckpointLocation(q)
	if err != nil {
		return result, err
	}
	// The worker owns the whole-operation deadline. A fixed HTTP timeout would
	// impose a new size ceiling on streaming a large completed artifact.
	client, err := objectClientTimeout(ctx, c, 0)
	if err != nil {
		return result, err
	}
	if q.Action == "restore" {
		object, getErr := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		if checkpointErrorCode(getErr, "NoSuchKey", "NotFound") {
			return result, nil
		}
		if getErr != nil {
			return result, getErr
		}
		defer object.Body.Close()
		if err = restoreCountSummaryArchive(ctx, object.Body, q.Directory); err != nil {
			return result, err
		}
		result.Found = true
		return result, nil
	}
	_, err = client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err == nil {
		result.Found = true
		return result, nil
	}
	if !checkpointErrorCode(err, "NoSuchKey", "NotFound") {
		return result, err // auth/network errors are not a cache miss
	}
	reader, writer := io.Pipe()
	done := make(chan error, 1)
	go func() {
		packErr := writeCountSummaryArchive(ctx, writer, q.Directory)
		_ = writer.CloseWithError(packErr)
		done <- packErr
	}()
	manager := transfermanager.New(client, func(o *transfermanager.Options) {
		o.Concurrency = 1
		o.PartSizeBytes = 8 << 20
	})
	_, uploadErr := manager.UploadObject(ctx, &transfermanager.UploadObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(key), Body: reader, IfNoneMatch: aws.String("*"),
	})
	_ = reader.CloseWithError(uploadErr)
	packErr := <-done
	if checkpointErrorCode(uploadErr, "PreconditionFailed") {
		// Another complete attempt won. The caller verifies its source/input
		// proof and all Parquet bytes when restoring; never overwrite it here.
		result.Found = true
		return result, nil
	}
	if err = errors.Join(uploadErr, packErr); err != nil {
		return result, err
	}
	result.Found = true
	return result, nil
}

func writeCountSummaryArchive(ctx context.Context, out io.Writer, directory string) error {
	archive := tar.NewWriter(out)
	for _, name := range countSummaryCheckpointFiles {
		if err := ctx.Err(); err != nil {
			return err
		}
		filePath := filepath.Join(directory, name)
		info, err := os.Lstat(filePath)
		if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 || name == "manifest.json" && info.Size() > 8<<20 {
			return errors.Join(err, errors.New("invalid completed checkpoint file"))
		}
		if err = archive.WriteHeader(&tar.Header{Name: name, Mode: 0o600, Size: info.Size(), Typeflag: tar.TypeReg}); err != nil {
			return err
		}
		input, err := os.Open(filePath)
		if err != nil {
			return err
		}
		_, copyErr := io.CopyN(archive, input, info.Size())
		if err = errors.Join(copyErr, input.Close()); err != nil {
			return err
		}
	}
	return archive.Close()
}

func restoreCountSummaryArchive(ctx context.Context, input io.Reader, destination string) error {
	if _, err := os.Lstat(destination); !os.IsNotExist(err) {
		return errors.New("checkpoint restore destination already exists")
	}
	private, err := os.MkdirTemp(filepath.Dir(destination), ".checkpoint-restore-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(private)
	archive := tar.NewReader(input)
	for _, name := range countSummaryCheckpointFiles {
		if err = ctx.Err(); err != nil {
			return err
		}
		header, headerErr := archive.Next()
		if headerErr != nil || header.Typeflag != tar.TypeReg || header.Name != name || header.Size <= 0 ||
			name == "manifest.json" && header.Size > 8<<20 {
			return errors.Join(headerErr, errors.New("invalid checkpoint archive entry"))
		}
		out, openErr := os.OpenFile(filepath.Join(private, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if openErr != nil {
			return openErr
		}
		_, copyErr := io.CopyN(out, archive, header.Size)
		if err = errors.Join(copyErr, out.Close()); err != nil {
			return err
		}
	}
	if _, err = archive.Next(); !errors.Is(err, io.EOF) {
		return errors.Join(err, errors.New("unexpected checkpoint archive entry"))
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	return os.Rename(private, destination)
}
