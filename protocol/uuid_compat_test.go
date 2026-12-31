package protocol

import (
	"github.com/google/uuid"
	"strings"
	"testing"
)

func TestUUIDCompatibility(t *testing.T) {
	const id = "0198f3d2-45d2-7000-8000-000000000010"
	for _, value := range []string{id, strings.ToUpper(id), strings.ReplaceAll(id, "-", ""), "urn:uuid:" + id, "{" + id + "}", "[" + id + "]", id[:35], "", strings.Replace(id, "7000", "6000", 1), strings.Replace(id, "8000", "c000", 1)} {
		for i := -1; i < len(value); i++ {
			s := value
			if i >= 0 {
				s = value[:i] + "?" + value[i+1:]
			}
			u, err := uuid.Parse(s)
			if validUUID(s) != (err == nil) || validUUIDv7(s) != (err == nil && u.Version() == 7 && u.Variant() == uuid.RFC4122) {
				t.Fatalf("changed UUID acceptance for %q", s)
			}
		}
	}
}
