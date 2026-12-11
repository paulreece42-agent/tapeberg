package s3

import (
	"net/http"
	"net/url"

	"github.com/paulreece42/tapeberg/internal/catalog"
)

// usageResponseWriter captures the status and actual response-body
// bytes. It intentionally does not implement io.ReaderFrom: io.Copy
// from ServeContent then goes through Write, which is what we count.
type usageResponseWriter struct {
	http.ResponseWriter
	status          int
	bytes           int64
	bytesReceived   int64
	restoreAccepted bool
	wroteHeader     bool
}

func (w *usageResponseWriter) WriteHeader(code int) {
	if w.wroteHeader {
		return
	}
	w.status = code
	w.wroteHeader = true
	w.ResponseWriter.WriteHeader(code)
}

func (w *usageResponseWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.bytes += int64(n)
	return n, err
}

func noteUsageBytesReceived(w http.ResponseWriter, n int64) {
	if u, ok := w.(*usageResponseWriter); ok {
		u.bytesReceived += n
	}
}

func noteUsageRestoreAccepted(w http.ResponseWriter) {
	if u, ok := w.(*usageResponseWriter); ok {
		u.restoreAccepted = true
	}
}

func usageCategoryFor(method, bucket, key string, q url.Values) string {
	if bucket == "" {
		if method == http.MethodGet {
			return "list_buckets"
		}
		return "other"
	}
	if key == "" {
		switch method {
		case http.MethodPut:
			return "create_bucket"
		case http.MethodHead:
			return "head_bucket"
		case http.MethodGet:
			if q.Has("location") {
				return "get_bucket_location"
			}
			return "list_bucket"
		case http.MethodDelete:
			return "delete_bucket"
		default:
			return "bucket_other"
		}
	}
	switch {
	case method == http.MethodPost && q.Has("uploads"):
		return "multipart_create"
	case method == http.MethodPut && q.Has("uploadId") && q.Has("partNumber"):
		return "multipart_upload"
	case method == http.MethodGet && q.Has("uploadId"):
		return "multipart_list"
	case method == http.MethodPost && q.Has("uploadId"):
		return "multipart_complete"
	case method == http.MethodDelete && q.Has("uploadId"):
		return "multipart_abort"
	case method == http.MethodDelete:
		return "delete_obj"
	case method == http.MethodPut && !q.Has("tagging"):
		return "put_obj"
	case method == http.MethodGet:
		return "get_obj"
	case method == http.MethodHead:
		return "head_obj"
	case method == http.MethodPost && q.Has("restore"):
		return "restore_obj"
	default:
		return "object_other"
	}
}

func (s *server) accountRequest(r *http.Request, u catalog.AuthUser, bucket, key string, w *usageResponseWriter) {
	if s.usage == nil {
		return
	}
	d := catalog.UsageCounters{Ops: 1}
	if w.status < 400 {
		d.SuccessfulOps = 1
		d.BytesSent = w.bytes
		d.BytesReceived = w.bytesReceived
		if w.restoreAccepted {
			d.RestoreRequests = 1
		}
	}
	s.usage.Record(catalog.UsagePrincipal(u), bucket, usageCategoryFor(r.Method, bucket, key, r.URL.Query()), d)
}
