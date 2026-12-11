package s3

// Object keys are user input from the S3 path, decoded (%2F -> '/') and
// never cleaned of '.' / '..' segments. CheckObjectKey refuses keys
// that would be dangerous anywhere a path is built from them.

import (
	"net/http"
	"strings"
)

const maxObjectKeyBytes = 1024 // the S3 limit

func CheckObjectKey(key string) error {
	if len(key) > maxObjectKeyBytes {
		return errS3("KeyTooLongError", "object key longer than 1024 bytes", http.StatusBadRequest)
	}
	if strings.ContainsRune(key, 0) {
		return errS3("InvalidArgument", "object key contains a NUL byte", http.StatusBadRequest)
	}
	if strings.HasPrefix(key, "/") {
		return errS3("InvalidArgument", "object key must not start with '/'", http.StatusBadRequest)
	}
	for _, seg := range strings.Split(key, "/") {
		if seg == "." || seg == ".." {
			return errS3("InvalidArgument", "object key must not contain '.' or '..' path segments", http.StatusBadRequest)
		}
	}
	return nil
}
