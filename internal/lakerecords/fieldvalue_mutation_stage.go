package lakerecords

import (
	"context"
	"path/filepath"

	"github.com/apache/arrow-go/v18/parquet/compress"
	"jsonstorage/internal/fieldvalue"
)

// These files are private, disposable input to one transaction, not durable
// publication receipts. Retrying rebuilds them from the same protected page.
// Row groups bound the additional encoding memory independently of page width.
func stageFieldValueMutation(ctx context.Context, dir string, batch fieldvalue.WriteBatch) (occurrences, postings string, err error) {
	occurrenceSink, err := newFieldValueOccurrenceSink(filepath.Join(dir, "occurrences.parquet"), 256)
	if err != nil {
		return "", "", err
	}
	defer func() {
		if occurrenceSink != nil {
			occurrenceSink.abort()
		}
	}()
	for _, record := range batch.Records {
		if err = ctx.Err(); err != nil {
			return "", "", err
		}
		for _, occurrence := range record.Occurrences {
			if err = appendFieldValueOccurrence(occurrenceSink, occurrence); err != nil {
				return "", "", err
			}
		}
	}
	file, err := occurrenceSink.finish()
	occurrenceSink = nil // finish owns cleanup, including its error paths
	if err != nil {
		return "", "", err
	}
	if file.present() {
		occurrences = filepath.Join(dir, file.Path)
	}
	postingSink, err := newFieldValueParquetSink(filepath.Join(dir, "postings.parquet"), fieldValuePostingArrowSchema(), 256, 256, compress.Codecs.Zstd, false, false)
	if err != nil {
		return "", "", err
	}
	defer func() {
		if postingSink != nil {
			postingSink.abort()
		}
	}()
	for _, posting := range fieldValuePostingRows(batch) {
		if err = ctx.Err(); err != nil {
			return "", "", err
		}
		if err = appendFieldValuePosting(postingSink, posting); err != nil {
			return "", "", err
		}
	}
	file, err = postingSink.finish()
	postingSink = nil
	if err != nil {
		return "", "", err
	}
	if file.present() {
		postings = filepath.Join(dir, file.Path)
	}
	return occurrences, postings, nil
}
