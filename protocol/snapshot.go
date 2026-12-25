package protocol

// SubjectDisposition tells a snapshot consumer whether to replace state.
// Incremental facts always require their own Inbox outcome and must not be
// skipped because an unrelated snapshot has a newer subject_version.
type SubjectDisposition string

const (
	ApplySnapshot      SubjectDisposition = "apply_snapshot"
	SkipStaleSnapshot  SubjectDisposition = "skip_stale_snapshot"
	ProcessIncremental SubjectDisposition = "process_incremental"
)

// ClassifyForSubject compares a snapshot against the last committed version.
// Equal versions are stale because the snapshot is already represented.
func ClassifyForSubject(event Envelope, committed *uint64) (SubjectDisposition, error) {
	if err := event.Validate(); err != nil {
		return "", err
	}
	if event.SubjectVersion == nil {
		return ProcessIncremental, nil
	}
	if committed != nil && *event.SubjectVersion <= *committed {
		return SkipStaleSnapshot, nil
	}
	return ApplySnapshot, nil
}
