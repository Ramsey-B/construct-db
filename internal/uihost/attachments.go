package uihost

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	_ "image/jpeg"
	"image/png"
	"io"
	"mime"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"golang.org/x/net/html"
	"jsonstorage/internal/modelwire"
)

const maxUploadBytes = 8 << 20
const maxExtractBytes = 16000

type attachmentStore struct {
	db     *sql.DB
	client *s3.Client
	bucket string
}
type attachment struct {
	ID         string    `json:"id"`
	Filename   string    `json:"filename"`
	MIME       string    `json:"mime"`
	Size       int64     `json:"size"`
	CreatedAt  time.Time `json:"created_at"`
	Key        string    `json:"-"`
	ExtractKey string    `json:"-"`
}

func newAttachmentStore(c Config, db *sql.DB) *attachmentStore {
	if c.UploadBucket == "" {
		return nil
	}
	var endpoint *string
	if c.UploadEndpoint != "" {
		endpoint = aws.String(c.UploadEndpoint)
	}
	client := s3.New(s3.Options{Region: c.UploadRegion, BaseEndpoint: endpoint, UsePathStyle: c.UploadEndpoint != "", Credentials: credentials.NewStaticCredentialsProvider(c.UploadAccessKey, c.UploadSecretKey, ""), HTTPClient: &http.Client{Timeout: 20 * time.Second}})
	return &attachmentStore{db: db, client: client, bucket: c.UploadBucket}
}

func (s *Server) threadAttachments(w http.ResponseWriter, r *http.Request, identity Identity, threadID string, parts []string) {
	w.Header().Set("Cache-Control", "no-store")
	if s.uploads == nil || s.chatStore == nil {
		writeError(w, 503, "uploads_unavailable", "Attachment storage is not configured")
		return
	}
	thread, err := s.chatStore.getThread(r.Context(), identity, threadID)
	// Attachments are private to the owner. Sharing/forking a transcript does not grant file access.
	if err != nil || thread.OwnerUserID != identity.UserID {
		writeError(w, 404, "not_found", "Chat attachment not found")
		return
	}
	if len(parts) == 0 && r.Method == http.MethodGet {
		s.uploads.cleanup(r.Context(), identity.TenantID)
		rows, err := s.uploads.db.QueryContext(r.Context(), `SELECT id,filename,sniffed_type,size,created_at FROM ui.attachments WHERE tenant_id=$1 AND thread_id=$2 AND owner_user_id=$3 ORDER BY created_at`, identity.TenantID, threadID, identity.UserID)
		if err != nil {
			writeError(w, 500, "attachment_failed", "Attachments could not be loaded")
			return
		}
		defer rows.Close()
		items := []attachment{}
		for rows.Next() {
			var item attachment
			if rows.Scan(&item.ID, &item.Filename, &item.MIME, &item.Size, &item.CreatedAt) != nil {
				writeError(w, 500, "attachment_failed", "Attachments could not be loaded")
				return
			}
			items = append(items, item)
		}
		if rows.Err() != nil {
			writeError(w, 500, "attachment_failed", "Attachments could not be loaded")
			return
		}
		allowText, allowVision, policyErr := s.attachmentPolicy(r.Context(), identity)
		if policyErr != nil {
			writeError(w, 500, "attachment_policy", "Attachment settings could not be loaded")
			return
		}
		writeJSON(w, 200, map[string]any{"attachments": items, "model_context": map[string]bool{"text": allowText, "images": allowVision}})
		return
	}
	if len(parts) == 0 && r.Method == http.MethodPost {
		s.uploadAttachment(w, r, identity, threadID)
		return
	}
	if len(parts) != 1 || r.Method != http.MethodGet {
		writeError(w, 405, "method_not_allowed", "Use GET or POST for attachments")
		return
	}
	item, err := s.uploads.get(r.Context(), identity, threadID, parts[0])
	if err != nil {
		writeError(w, 404, "not_found", "Chat attachment not found")
		return
	}
	raw, err := s.uploads.read(r.Context(), item.Key, maxUploadBytes)
	if err != nil {
		writeError(w, 502, "attachment_unavailable", "Attachment could not be read")
		return
	}
	w.Header().Set("Content-Type", item.MIME)
	disposition := "attachment"
	if strings.HasPrefix(item.MIME, "image/") {
		disposition = "inline"
	}
	w.Header().Set("Content-Disposition", mime.FormatMediaType(disposition, map[string]string{"filename": item.Filename}))
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; sandbox")
	w.Write(raw)
}

func (s *Server) uploadAttachment(w http.ResponseWriter, r *http.Request, identity Identity, threadID string) {
	r.Body = http.MaxBytesReader(w, r.Body, maxUploadBytes+(64<<10))
	if err := r.ParseMultipartForm(maxUploadBytes); err != nil {
		writeError(w, 413, "upload_too_large", "Choose a file smaller than 8 MB")
		return
	}
	defer r.MultipartForm.RemoveAll()
	file, header, err := r.FormFile("file")
	if err != nil {
		writeError(w, 400, "file_required", "Choose a file to attach")
		return
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, maxUploadBytes+1))
	if err != nil || len(raw) > maxUploadBytes {
		writeError(w, 413, "upload_too_large", "Choose a file smaller than 8 MB")
		return
	}
	name := filepath.Base(strings.ReplaceAll(header.Filename, "\\", "/"))
	if name == "." || len(name) > 200 || strings.ContainsAny(name, "\x00\r\n") {
		writeError(w, 400, "invalid_filename", "Invalid filename")
		return
	}
	normalized, kind, extract, err := prepareAttachment(r.Context(), name, raw)
	if err != nil {
		writeError(w, 400, "unsupported_attachment", err.Error())
		return
	}
	tx, err := s.uploads.db.BeginTx(r.Context(), nil)
	if err != nil {
		writeError(w, 500, "attachment_failed", "Upload could not be saved")
		return
	}
	defer tx.Rollback()
	// Serialize per thread so simultaneous uploads cannot bypass its size/count cap.
	var owner string
	err = tx.QueryRowContext(r.Context(), `SELECT owner_user_id FROM ui.chat_threads WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, identity.TenantID, threadID).Scan(&owner)
	if err != nil || owner != identity.UserID {
		writeError(w, 404, "not_found", "Chat not found")
		return
	}
	var count, total int64
	if err = tx.QueryRowContext(r.Context(), `SELECT count(*),COALESCE(sum(size),0) FROM ui.attachments WHERE tenant_id=$1 AND thread_id=$2`, identity.TenantID, threadID).Scan(&count, &total); err != nil {
		writeError(w, 500, "attachment_failed", "Upload could not be saved")
		return
	}
	if count >= 40 || total+int64(len(normalized)) > 64<<20 {
		writeError(w, 400, "attachment_limit", "This chat has reached its attachment limit (40 files or 64 MB)")
		return
	}
	id := randomID("file_")
	scope := sha256.Sum256([]byte(identity.TenantID))
	key := "ui/attachments/" + hex.EncodeToString(scope[:]) + "/" + id
	_, err = s.uploads.client.PutObject(r.Context(), &s3.PutObjectInput{Bucket: &s.uploads.bucket, Key: &key, Body: bytes.NewReader(normalized), ContentType: &kind})
	if err != nil {
		writeError(w, 502, "upload_failed", "File could not be stored. Try again.")
		return
	}
	extractKey := ""
	if extract != "" {
		extractKey = key + ".txt"
		_, err = s.uploads.client.PutObject(r.Context(), &s3.PutObjectInput{Bucket: &s.uploads.bucket, Key: &extractKey, Body: strings.NewReader(extract)})
	}
	digest := sha256.Sum256(normalized)
	item := attachment{ID: id, Filename: name, MIME: kind, Size: int64(len(normalized))}
	if err == nil {
		err = tx.QueryRowContext(r.Context(), `INSERT INTO ui.attachments(tenant_id,id,owner_user_id,thread_id,sniffed_type,sha256,size,bucket_key,extract_key,filename) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) RETURNING created_at`, identity.TenantID, id, identity.UserID, threadID, kind, hex.EncodeToString(digest[:]), len(normalized), key, extractKey, name).Scan(&item.CreatedAt)
	}
	if err == nil {
		err = tx.Commit()
	}
	if err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 3*time.Second)
		defer cancel()
		for _, k := range []string{key, extractKey} {
			if k != "" {
				s.uploads.client.DeleteObject(cleanup, &s3.DeleteObjectInput{Bucket: &s.uploads.bucket, Key: &k})
			}
		}
		writeError(w, 500, "attachment_failed", "Upload could not be saved")
		return
	}
	writeJSON(w, 201, item)
}

func prepareAttachment(ctx context.Context, name string, raw []byte) ([]byte, string, string, error) {
	fail := func(message string) ([]byte, string, string, error) { return nil, "", "", errors.New(message) }
	if len(raw) == 0 {
		return fail("The file is empty")
	}
	ext := strings.ToLower(filepath.Ext(name))
	kind := http.DetectContentType(raw)
	if ext == ".png" || ext == ".jpg" || ext == ".jpeg" {
		if kind != "image/png" && kind != "image/jpeg" {
			return fail("The file contents do not match a PNG or JPEG image")
		}
		config, _, err := image.DecodeConfig(bytes.NewReader(raw))
		if err != nil || config.Width < 1 || config.Height < 1 || int64(config.Width)*int64(config.Height) > 16_000_000 {
			return fail("Choose an image smaller than 16 megapixels")
		}
		img, _, err := image.Decode(bytes.NewReader(raw))
		if err != nil {
			return fail("The image could not be read")
		}
		var clean bytes.Buffer
		if err = png.Encode(&clean, img); err != nil || clean.Len() > maxUploadBytes {
			return fail("The normalized image exceeds 8 MB")
		}
		return clean.Bytes(), "image/png", "", nil
	}
	if ext == ".pdf" {
		if !bytes.HasPrefix(raw, []byte("%PDF-")) {
			return fail("The file contents do not match a PDF")
		}
		dir, err := os.MkdirTemp("", "ui-extract-")
		if err != nil {
			return fail("PDF extraction is unavailable")
		}
		defer os.RemoveAll(dir)
		path := filepath.Join(dir, "input.pdf")
		if os.WriteFile(path, raw, 0600) != nil {
			return fail("PDF extraction is unavailable")
		}
		bounded, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		info, err := exec.CommandContext(bounded, "pdfinfo", path).Output()
		if err != nil {
			return fail("This PDF could not be read")
		}
		pages := 0
		for _, line := range strings.Split(string(info), "\n") {
			if strings.HasPrefix(line, "Pages:") {
				fmt.Sscanf(line, "Pages: %d", &pages)
			}
		}
		if pages < 1 || pages > 40 {
			return fail("PDFs must contain at most 40 pages")
		}
		output := &cappedExtract{limit: maxExtractBytes + 1}
		command := exec.CommandContext(bounded, "pdftotext", "-layout", "-nopgbrk", path, "-")
		command.Stdout = output
		if command.Run() != nil {
			return fail("PDF text could not be extracted")
		}
		return raw, "application/pdf", boundedExtract(output.String()), nil
	}
	allowed := map[string]bool{".txt": true, ".md": true, ".csv": true, ".tsv": true, ".json": true, ".html": true, ".htm": true, ".log": true}
	if !allowed[ext] || !utf8.Valid(raw) || bytes.IndexByte(raw, 0) >= 0 {
		return fail("Supported files: PNG, JPEG, PDF, TXT, Markdown, CSV, TSV, JSON and HTML")
	}
	if ext == ".json" && !json.Valid(raw) {
		return fail("This JSON file is invalid")
	}
	text := string(raw)
	if ext == ".html" || ext == ".htm" {
		var out strings.Builder
		tokenizer := html.NewTokenizer(bytes.NewReader(raw))
		skip := false
		for {
			kind := tokenizer.Next()
			if kind == html.ErrorToken {
				break
			}
			token := tokenizer.Token()
			if kind == html.StartTagToken && (token.Data == "script" || token.Data == "style") {
				skip = true
			}
			if kind == html.EndTagToken && (token.Data == "script" || token.Data == "style") {
				skip = false
			}
			if kind == html.TextToken && !skip {
				out.WriteString(token.Data)
				out.WriteByte(' ')
			}
		}
		text = out.String()
	}
	return raw, "text/plain; charset=utf-8", boundedExtract(text), nil
}
func boundedExtract(text string) string {
	return boundedText(text, maxExtractBytes)
}

// Drain subprocess output without allowing compressed PDFs to expand into an
// unbounded temporary file or memory buffer. The process also has a time limit.
type cappedExtract struct {
	bytes.Buffer
	limit int
}

func (b *cappedExtract) Write(p []byte) (int, error) {
	if remaining := b.limit - b.Len(); remaining > 0 {
		b.Buffer.Write(p[:min(remaining, len(p))])
	}
	return len(p), nil
}
func boundedText(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	raw := []byte(text)[:limit]
	for !utf8.Valid(raw) {
		raw = raw[:len(raw)-1]
	}
	return string(raw) + "\n[Extract truncated]"
}
func (s *attachmentStore) get(ctx context.Context, identity Identity, threadID, id string) (attachment, error) {
	var item attachment
	err := s.db.QueryRowContext(ctx, `SELECT id,filename,sniffed_type,size,created_at,bucket_key,extract_key FROM ui.attachments WHERE tenant_id=$1 AND thread_id=$2 AND owner_user_id=$3 AND id=$4`, identity.TenantID, threadID, identity.UserID, id).Scan(&item.ID, &item.Filename, &item.MIME, &item.Size, &item.CreatedAt, &item.Key, &item.ExtractKey)
	return item, err
}
func (s *attachmentStore) read(ctx context.Context, key string, limit int64) ([]byte, error) {
	result, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &key})
	if err != nil {
		return nil, err
	}
	defer result.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(result.Body, limit+1))
	if len(raw) > int(limit) {
		return nil, errors.New("attachment exceeds bound")
	}
	return raw, err
}

func (s *Server) attachmentContext(ctx context.Context, identity Identity, threadID string, ids []string) ([]map[string]any, []modelwire.Image, error) {
	if len(ids) > 4 {
		return nil, nil, errors.New("Attach at most four files per message")
	}
	contextFiles := []map[string]any{}
	images := []modelwire.Image{}
	if len(ids) == 0 {
		return contextFiles, images, nil
	}
	if s.uploads == nil {
		return nil, nil, errors.New("Attachment storage is unavailable")
	}
	allowText, allowVision, err := s.attachmentPolicy(ctx, identity)
	if err != nil {
		return nil, nil, errors.New("Attachment policy could not be loaded")
	}
	seen := map[string]bool{}
	for _, id := range ids {
		if seen[id] {
			continue
		}
		seen[id] = true
		item, err := s.uploads.get(ctx, identity, threadID, id)
		if err != nil {
			return nil, nil, errors.New("Attachment is not available in this chat")
		}
		entry := map[string]any{"filename": item.Filename, "type": item.MIME}
		if item.ExtractKey != "" && allowText {
			raw, err := s.uploads.read(ctx, item.ExtractKey, maxExtractBytes+100)
			if err != nil {
				return nil, nil, errors.New("Attachment text could not be read")
			}
			// Four attachments must still fit alongside screen and tool context.
			entry["text"] = boundedText(string(raw), 6000)
		} else if strings.HasPrefix(item.MIME, "image/") && allowVision {
			raw, err := s.uploads.read(ctx, item.Key, maxUploadBytes)
			if err != nil {
				return nil, nil, errors.New("Attachment image could not be read")
			}
			images = append(images, modelwire.Image{MIME: item.MIME, Data: raw})
		} else {
			entry["notice"] = "Contents were not sent to the model because file context or image understanding is disabled. Do not claim to have read this file."
		}
		contextFiles = append(contextFiles, entry)
	}
	return contextFiles, images, nil
}

func (s *Server) attachmentPolicy(ctx context.Context, identity Identity) (bool, bool, error) {
	allowText, allowVision := s.config.AllowFileContext, s.config.AllowVision
	err := s.uploads.db.QueryRowContext(ctx, `SELECT allow_file_extract_to_model,allow_vision FROM ui.tenant_model_policies WHERE tenant_id=$1`, identity.TenantID).Scan(&allowText, &allowVision)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, false, err
	}
	return allowText, allowVision && s.config.ModelSupportsVision, nil
}

// Failed bucket deletes stay queued durably and are retried on the next file
// listing or chat deletion. Metadata/access disappear in the chat transaction.
func (s *attachmentStore) cleanup(ctx context.Context, tenant string) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rows, err := s.db.QueryContext(ctx, `SELECT bucket_key FROM ui.attachment_cleanup WHERE tenant_id=$1 LIMIT 100`, tenant)
	if err != nil {
		return
	}
	keys := []string{}
	for rows.Next() {
		var key string
		if rows.Scan(&key) == nil {
			keys = append(keys, key)
		}
	}
	rows.Close()
	for _, key := range keys {
		if _, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &s.bucket, Key: &key}); err == nil {
			s.db.ExecContext(ctx, `DELETE FROM ui.attachment_cleanup WHERE tenant_id=$1 AND bucket_key=$2`, tenant, key)
		}
	}
}
