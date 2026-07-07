package uuidv7

import (
	"regexp"
	"strings"
)

var v7Pattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-7[0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$`)

func Valid(s string) bool {
	return v7Pattern.MatchString(strings.TrimSpace(s))
}
