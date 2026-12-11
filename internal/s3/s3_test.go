package s3

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"

	"github.com/paulreece42/tapeberg/internal/catalog"
	"github.com/paulreece42/tapeberg/internal/logx"
)

func TestIsCloudTierRequest(t *testing.T) {
	if isCloudTierRequest(http.Header{}) {
		t.Fatal("empty headers must not be treated as cloud-tier")
	}
	h := http.Header{}
	h.Set("x-rgw-cloud", "true")
	if !isCloudTierRequest(h) {
		t.Fatal("x-rgw-cloud: true should mark a cloud-tier request")
	}
	h = http.Header{}
	h.Set("X-Amz-Meta-Rgwx-Source-Key", "bucket/key")
	if !isCloudTierRequest(h) {
		t.Fatal("rgwx-source-key metadata should mark a cloud-tier request")
	}
	h = http.Header{}
	h.Set("X-Amz-Meta-Other", "value")
	if isCloudTierRequest(h) {
		t.Fatal("unrelated metadata must not mark a cloud-tier request")
	}
}

func TestMultipartETagFromRequest(t *testing.T) {
	req := completeMultipartXML{Parts: []completePartXML{{PartNumber: 1, ETag: `""`}}}
	if got, want := multipartETagFromRequest(req), "d41d8cd98f00b204e9800998ecf8427e-1"; got != want {
		t.Fatalf("multipartETagFromRequest = %q, want %q", got, want)
	}
	req.Parts[0].ETag = "not-hex"
	if got := multipartETagFromRequest(req); got != "" {
		t.Fatalf("invalid ETag should return empty, got %q", got)
	}
}

func TestNotFoundOrMapping(t *testing.T) {
	err := notFoundOr(fmt.Errorf("lookup: %w", catalog.ErrNotFound), "NoSuchKey", "key does not exist")
	se, ok := err.(*errS3T)
	if !ok {
		t.Fatalf("expected *errS3T, got %T", err)
	}
	if se.code != "NoSuchKey" || se.status != 404 {
		t.Fatalf("ErrNotFound: got code=%q status=%d", se.code, se.status)
	}

	err = notFoundOr(fmt.Errorf("dial tcp: connection refused"), "NoSuchKey", "key does not exist")
	se, ok = err.(*errS3T)
	if !ok {
		t.Fatalf("expected errS3T, got %T", err)
	}
	if se.code != "InternalError" || se.status != 500 {
		t.Fatalf("transient: got code=%q status=%d", se.code, se.status)
	}
}

func TestCheckObjectKey(t *testing.T) {
	ok := []string{
		"photos.tar", "dir/sub/file.txt", "a..b", "..x", "x..", "...", "dir/.hidden",
		strings.Repeat("k", 1024),
	}
	bad := []string{
		"..", "../x", "../../etc/cron.d/evil", "a/../../b", "a/..", "./x", "a/./b",
		"/etc/passwd", "a\x00b", strings.Repeat("k", 1025),
	}
	for _, k := range ok {
		if err := CheckObjectKey(k); err != nil {
			t.Errorf("CheckObjectKey(%q) = %v, want ok", k, err)
		}
	}
	for _, k := range bad {
		if err := CheckObjectKey(k); err == nil {
			t.Errorf("CheckObjectKey(%q) = nil, want refusal", k)
		}
	}
}

func TestS3ErrorLogging(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/bucket/missing-key", nil)

	out := logx.CaptureForTest(slog.LevelDebug, func() {
		logS3Error(req, errS3("NoSuchKey", "key does not exist", http.StatusNotFound))
	})
	if !strings.Contains(out, "s3: GET /bucket/missing-key: NoSuchKey: key does not exist") {
		t.Fatalf("S3 4xx debug log missing:\n%s", out)
	}

	out = logx.CaptureForTest(slog.LevelInfo, func() {
		logS3Error(req, errS3("NoSuchKey", "key does not exist", http.StatusNotFound))
	})
	if strings.Contains(out, "NoSuchKey") {
		t.Fatalf("expected client errors must not spam INFO:\n%s", out)
	}

	out = logx.CaptureForTest(slog.LevelInfo, func() {
		logS3Error(req, errors.New("catalog unavailable"))
	})
	if !strings.Contains(out, "s3: GET /bucket/missing-key: catalog unavailable") {
		t.Fatalf("S3 internal error was silent:\n%s", out)
	}
}

func TestUserMetadataFromHeader(t *testing.T) {
	h := http.Header{}
	h.Add("X-Amz-Meta-Rgwx-Source-Mtime", "1700000000")
	h.Add("X-Amz-Meta-Rgwx-Source-Key", "bucket/key")
	h.Add("X-Amz-Meta-Empty", "")
	h.Add("Content-Type", "text/plain")

	got := userMetadataFromHeader(h)
	want := map[string]string{
		"rgwx-source-mtime": "1700000000",
		"rgwx-source-key":   "bucket/key",
		"empty":             "",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("userMetadataFromHeader = %#v, want %#v", got, want)
	}
	if got := userMetadataFromHeader(http.Header{}); got != nil {
		t.Fatalf("empty headers should yield nil metadata, got %#v", got)
	}
}

func TestUsageCategory(t *testing.T) {
	cases := []struct {
		method, bucket, key string
		query               string
		want                string
	}{
		{http.MethodGet, "", "", "", "list_buckets"},
		{http.MethodPut, "b", "", "", "create_bucket"},
		{http.MethodGet, "b", "", "", "list_bucket"},
		{http.MethodGet, "b", "", "location", "get_bucket_location"},
		{http.MethodPut, "b", "k", "", "put_obj"},
		{http.MethodGet, "b", "k", "", "get_obj"},
		{http.MethodHead, "b", "k", "", "head_obj"},
		{http.MethodDelete, "b", "k", "", "delete_obj"},
		{http.MethodPost, "b", "k", "restore", "restore_obj"},
		{http.MethodPost, "b", "k", "uploads", "multipart_create"},
		{http.MethodPut, "b", "k", "uploadId=u&partNumber=1", "multipart_upload"},
		{http.MethodGet, "b", "k", "uploadId=u", "multipart_list"},
		{http.MethodPost, "b", "k", "uploadId=u", "multipart_complete"},
		{http.MethodDelete, "b", "k", "uploadId=u", "multipart_abort"},
	}
	for _, tc := range cases {
		q, _ := url.ParseQuery(tc.query)
		if got := usageCategoryFor(tc.method, tc.bucket, tc.key, q); got != tc.want {
			t.Errorf("usageCategory(%s %q %q ?%s) = %q, want %q", tc.method, tc.bucket, tc.key, tc.query, got, tc.want)
		}
	}
}
