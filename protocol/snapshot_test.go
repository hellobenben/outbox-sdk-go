package protocol_test

import (
	"testing"

	"github.com/hellobenben/outbox-sdk-go/protocol"
)

func TestSnapshotOrderingKeepsIndependentIncrementalFacts(t *testing.T) {
	newer := validEnvelope()
	current := uint64(6)
	disposition, err := protocol.ClassifyForSubject(newer, &current)
	if err != nil || disposition != protocol.ApplySnapshot {
		t.Fatalf("new snapshot disposition=%s err=%v", disposition, err)
	}
	current = 7
	older := validEnvelope()
	olderVersion := uint64(6)
	older.SubjectVersion = &olderVersion
	disposition, err = protocol.ClassifyForSubject(older, &current)
	if err != nil || disposition != protocol.SkipStaleSnapshot {
		t.Fatalf("old snapshot disposition=%s err=%v", disposition, err)
	}
	incremental := validEnvelope()
	incremental.EventID = "0198f3d2-45d2-7000-8000-000000000099"
	incremental.SubjectVersion = nil
	disposition, err = protocol.ClassifyForSubject(incremental, &current)
	if err != nil || disposition != protocol.ProcessIncremental {
		t.Fatalf("incremental disposition=%s err=%v", disposition, err)
	}
}
