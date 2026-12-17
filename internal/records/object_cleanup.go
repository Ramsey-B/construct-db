package records

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

var batchIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)
var s3PathPattern = regexp.MustCompile(`^[a-zA-Z0-9._/-]+$`)

// The catalog supplies an exact generated batch ID, never an arbitrary prefix
// from a record. No recursive filesystem deletion or bucket-wide listing exists.
func ownedDestination(root, destination, id string) error {
	root = strings.TrimRight(root, "/")
	if !batchIDPattern.MatchString(id) || destination != root+"/"+id {
		return fmt.Errorf("cleanup destination does not match its owned batch ID and configured prefix")
	}
	if strings.HasPrefix(root, "s3://") {
		u, err := url.Parse(root)
		if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || len(u.Path) < 2 || !s3PathPattern.MatchString(u.Host+u.Path) {
			return fmt.Errorf("maintenance needs a safe S3 bucket and nonempty prefix")
		}
		for _, segment := range strings.Split(u.Path, "/") {
			if segment == "." || segment == ".." {
				return fmt.Errorf("unsafe S3 path segment")
			}
		}
		return nil
	}
	if root == "" || strings.Contains(root, "://") {
		return fmt.Errorf("maintenance requires a local directory or s3:// prefix")
	}
	abs, err := filepath.Abs(root)
	if err != nil || abs == string(filepath.Separator) {
		return fmt.Errorf("maintenance cannot own a filesystem root")
	}
	return nil
}

type objectClient struct{ endpoint, key, secret, region string }

func shaHex(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
func mac(key []byte, value string) []byte {
	h := hmac.New(sha256.New, key)
	_, _ = h.Write([]byte(value))
	return h.Sum(nil)
}

// Narrow SigV4 adapter for path-style, static-credential local S3. DuckDB remains
// the reader/writer; this adapter supports only versioning inspection and DELETE.
func (c *objectClient) request(ctx context.Context, method, object, query string) (*http.Response, error) {
	u, err := url.Parse(object)
	if err != nil || u.Scheme != "s3" || u.Host == "" {
		return nil, fmt.Errorf("invalid owned S3 object")
	}
	if !(method == "DELETE" && query == "" && u.Path != "") && !(method == "GET" && query == "versioning=" && u.Path == "") {
		return nil, fmt.Errorf("unsupported cleanup request")
	}
	endpoint, err := url.Parse(c.endpoint)
	if err != nil {
		return nil, err
	}
	endpoint.Path = "/" + u.Host + u.Path
	endpoint.RawQuery = query
	req, err := http.NewRequestWithContext(ctx, method, endpoint.String(), nil)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	date := now.Format("20060102")
	stamp := now.Format("20060102T150405Z")
	payload := shaHex(nil)
	req.Header.Set("X-Amz-Date", stamp)
	req.Header.Set("X-Amz-Content-Sha256", payload)
	headers := "host:" + req.URL.Host + "\nx-amz-content-sha256:" + payload + "\nx-amz-date:" + stamp + "\n"
	signed := "host;x-amz-content-sha256;x-amz-date"
	canonical := strings.Join([]string{method, req.URL.EscapedPath(), query, headers, signed, payload}, "\n")
	scope := date + "/" + c.region + "/s3/aws4_request"
	toSign := "AWS4-HMAC-SHA256\n" + stamp + "\n" + scope + "\n" + shaHex([]byte(canonical))
	key := mac(mac(mac(mac([]byte("AWS4"+c.secret), date), c.region), "s3"), "aws4_request")
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+c.key+"/"+scope+", SignedHeaders="+signed+", Signature="+hex.EncodeToString(mac(key, toSign)))
	client := http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return client.Do(req)
}

func (c *objectClient) checkUnversioned(ctx context.Context, root string) error {
	u, err := url.Parse(root)
	if err != nil {
		return err
	}
	resp, err := c.request(ctx, "GET", "s3://"+u.Host, "versioning=")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("bucket versioning inspection returned HTTP %d; cleanup deferred", resp.StatusCode)
	}
	var config struct {
		XMLName xml.Name
		Status  string `xml:"Status"`
	}
	if err = xml.NewDecoder(io.LimitReader(resp.Body, 65536)).Decode(&config); err != nil {
		return err
	}
	if config.XMLName.Local != "VersioningConfiguration" || config.Status != "" {
		return fmt.Errorf("cleanup requires an unversioned bucket; versioned storage needs a separate version-retention policy")
	}
	return nil
}

func (s *Store) deleteOwnedObject(ctx context.Context, object string) error {
	if strings.HasPrefix(object, "s3://") {
		resp, err := s.objectClient.request(ctx, "DELETE", object, "")
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 65536))
		if resp.StatusCode != http.StatusNoContent {
			return fmt.Errorf("owned object deletion returned HTTP %d; cleanup remains pending", resp.StatusCode)
		}
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	info, err := os.Lstat(object)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.IsDir() {
		return fmt.Errorf("refusing to remove a directory as an archive object")
	}
	err = os.Remove(object)
	if os.IsNotExist(err) {
		return nil
	}
	return err
}
