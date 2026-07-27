package consumer

import (
	"encoding/json"
	"errors"
)

// ErrPoisonPayload marks an unrecoverable payload error.
// When returned (possibly wrapped) from a Wrap handler, the middleware Confirms
// with result=false and Acks; it must not requeue indefinitely.
var ErrPoisonPayload = errors.New("outbox: poison payload")

// IsPoisonJSONError reports whether err is a JSON syntax or type mismatch error
// that should be treated as a poison payload per the consumer contract.
func IsPoisonJSONError(err error) bool {
	if err == nil {
		return false
	}
	var syn *json.SyntaxError
	var typ *json.UnmarshalTypeError
	return errors.As(err, &syn) || errors.As(err, &typ)
}
