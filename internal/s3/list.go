// ListObjects bucket listing: entry XML shared by ListObjectsV1/V2.
package s3

import (
	"net/http"
	"strconv"

	"github.com/paulreece42/tapeberg/internal/catalog"
)

func (s *server) listBucketEntries(bucket string, r *http.Request) ([]catalog.ListEntry, bool, error) {
	q := r.URL.Query()
	marker := q.Get("marker")
	if q.Get("list-type") == "2" {
		if t := q.Get("continuation-token"); t != "" {
			marker = t
		} else if sa := q.Get("start-after"); sa != "" {
			marker = "k:" + sa // start-after is strictly-after, first page only
		}
	}
	mk := 1000
	if v := q.Get("max-keys"); v != "" {
		if n, e := strconv.Atoi(v); e == nil && n >= 0 && n < 1000 {
			mk = n
		}
	}
	objs, err := catalog.ListAllOrdered(s.db, bucket, q.Get("prefix"), s.user(r))
	if err != nil {
		return nil, false, err
	}
	page, truncated := catalog.PaginateAndRollup(objs, q.Get("prefix"), marker, q.Get("delimiter"), mk)
	return page, truncated, nil
}

type commonPrefixXML struct {
	Prefix string `xml:"Prefix"`
}
