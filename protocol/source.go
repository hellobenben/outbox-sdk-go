package protocol

import (
	"regexp"
	"strings"
)

var parentPattern = regexp.MustCompile("^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$")
var stateKey = regexp.MustCompile("^(?:[a-z][a-z0-9_*/-]{0,255}|[a-z0-9][a-z0-9_*/-]{0,240}@[a-z][a-z0-9_*/-]{0,13})$")

// ValidSource checks optional provenance independently of the v1 envelope.
func ValidSource(p, state string) bool {
	if len(p) != 55 || !parentPattern.MatchString(p) || p[3:35] == strings.Repeat("0", 32) || p[36:52] == strings.Repeat("0", 16) || len(state) > 512 {
		return false
	}
	if state == "" {
		return true
	}
	seen := map[string]bool{}
	for _, entry := range strings.Split(state, ",") {
		k, v, ok := strings.Cut(strings.Trim(entry, " "), "=")
		if !ok || !stateKey.MatchString(k) || seen[k] || len(seen) >= 32 || len(v) == 0 || len(v) > 256 {
			return false
		}
		for _, c := range v {
			if c < 32 || c > 126 || c == '=' {
				return false
			}
		}
		seen[k] = true
	}
	return true
}
