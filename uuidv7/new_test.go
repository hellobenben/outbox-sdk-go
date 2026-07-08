package uuidv7

import "testing"

func TestNewValidV7(t *testing.T) {
	id, err := New()
	if err != nil {
		t.Fatal(err)
	}
	if !Valid(id) {
		t.Fatalf("expected valid uuid v7, got %q", id)
	}
}
