package ops

import (
	"context"
	"database/sql"
	"io"

	"github.com/paulreece42/tapeberg/internal/cache"
	"github.com/paulreece42/tapeberg/internal/catalog"
	"github.com/paulreece42/tapeberg/internal/config"
)

// IngestStream stages r into the upload cache, records the object and
// queues it for tape in one transaction, rolling back the cache entry
// if the catalog insert fails.
func IngestStream(ctx context.Context, db *sql.DB, cfg config.Config, bucket, key string, r io.Reader, pool string, owner int64, ownerUID string, meta map[string]string) (*catalog.Object, error) {
	st, err := cfg.UploadCache().Put(ctx, "obj-", r)
	if err != nil {
		return nil, err
	}
	obj, err := catalog.RecordStagedObject(db, bucket, key, pool, owner, ownerUID, meta, st.Size, st.SHA256, st.MD5, st.Locator)
	if err != nil {
		_ = cache.DeleteLogged(ctx, cfg.UploadCache(), st.Locator, "ingest catalog rollback")
		return nil, err
	}
	return obj, nil
}
