package confirm

import (
	"errors"
	"fmt"
	"net/http"
)

// StatusError is returned when Confirm receives a non-2xx HTTP response.
type StatusError struct {
	StatusCode int
	Body       string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("confirm failed status %d: %s", e.StatusCode, e.Body)
}

// IsTerminal reports whether Confirm failed with 404/409, where requeue would
// not help and the MQ message should be Ack-drained.
func IsTerminal(err error) bool {
	var se *StatusError
	if !errors.As(err, &se) {
		return false
	}
	return se.StatusCode == http.StatusNotFound || se.StatusCode == http.StatusConflict
}
