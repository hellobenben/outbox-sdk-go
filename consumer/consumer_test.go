package consumer

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hellobenben/outbox-sdk-go/protocol"
	"gorm.io/gorm"
)

// dummyDB stands in for a host transaction in control-flow unit tests. Fake
// repositories, handlers and transactors never call methods on it.
var dummyDB = &gorm.DB{}

type fakeRepository struct {
	mu          sync.Mutex
	claims      map[string]ClaimResult
	records     map[string]Claim
	quarantine  []Quarantine
	repairs     []RepairRequest
	replays     []ReplayRequest
	completions []RecoveryOutcome
}

func newFakeRepository() *fakeRepository {
	return &fakeRepository{claims: map[string]ClaimResult{}, records: map[string]Claim{}}
}

func claimKey(group string, message protocol.Message) string {
	return group + "/" + message.Envelope.EventID
}

func (r *fakeRepository) Claim(_ context.Context, _ *gorm.DB, claim Claim) (ClaimResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := claimKey(claim.Group, claim.Message)
	if previous, ok := r.records[key]; ok {
		if previous.Message.Fingerprint() != claim.Message.Fingerprint() {
			return ClaimResult{State: ClaimConflict}, nil
		}
		return ClaimResult{State: ClaimDuplicate}, nil
	}
	result := ClaimResult{State: ClaimInserted}
	r.claims[key] = result
	r.records[key] = claim
	return result, nil
}

func (r *fakeRepository) Quarantine(_ context.Context, _ *gorm.DB, item Quarantine) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, previous := range r.quarantine {
		if previous.Group == item.Group && previous.Delivery.Position.Partition == item.Delivery.Position.Partition && previous.Delivery.Position.Offset == item.Delivery.Position.Offset {
			return nil
		}
	}
	r.quarantine = append(r.quarantine, item)
	return nil
}

func (r *fakeRepository) Repair(_ context.Context, _ *gorm.DB, request RepairRequest) (RecoveryResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.repairs = append(r.repairs, request)
	return RecoveryResult{AuditID: int64(len(r.repairs))}, nil
}

func (r *fakeRepository) Replay(_ context.Context, _ *gorm.DB, request ReplayRequest) (RecoveryResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.replays = append(r.replays, request)
	return RecoveryResult{AuditID: int64(len(r.replays))}, nil
}

func (r *fakeRepository) CompleteRecovery(_ context.Context, _ *gorm.DB, _ int64, outcome RecoveryOutcome, _ *uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.completions = append(r.completions, outcome)
	return nil
}

func (r *fakeRepository) snapshot() (*fakeRepository, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	clone := newFakeRepository()
	for key, value := range r.claims {
		clone.claims[key] = value
	}
	for key, value := range r.records {
		clone.records[key] = value
	}
	clone.quarantine = append(clone.quarantine, r.quarantine...)
	clone.repairs = append(clone.repairs, r.repairs...)
	clone.replays = append(clone.replays, r.replays...)
	return clone, nil
}

func (r *fakeRepository) restore(snapshot *fakeRepository) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.claims, r.records, r.quarantine, r.repairs, r.replays = snapshot.claims, snapshot.records, snapshot.quarantine, snapshot.repairs, snapshot.replays
}

type fakeTransactor struct {
	mu         sync.Mutex
	repository *fakeRepository
	failCommit atomic.Bool
	concurrent bool
}

func (t *fakeTransactor) InTransaction(ctx context.Context, fn func(*gorm.DB) error) error {
	if t.concurrent {
		return fn(dummyDB)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	snapshot, err := t.repository.snapshot()
	if err != nil {
		return err
	}
	if err := fn(dummyDB); err != nil {
		t.repository.restore(snapshot)
		return err
	}
	if t.failCommit.Load() {
		t.repository.restore(snapshot)
		return errors.New("injected commit failure")
	}
	return nil
}

type fakeSource struct {
	mu             sync.Mutex
	assignments    []Assignment
	queues         map[string][]Delivery
	next           map[string]int
	committed      map[string]int
	commits        []Delivery
	commitFailures int
	stale          map[string]bool
	resets         int
}

func newFakeSource() *fakeSource {
	return &fakeSource{queues: map[string][]Delivery{}, next: map[string]int{}, committed: map[string]int{}, stale: map[string]bool{}}
}

func partitionKey(partition Partition) string {
	return fmt.Sprintf("%s/%s/%d", partition.Stream, partition.Topic, partition.ID)
}

func (s *fakeSource) Assignments(context.Context) ([]Assignment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Assignment(nil), s.assignments...), nil
}

func (s *fakeSource) Poll(ctx context.Context, assignment Assignment) (Delivery, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := partitionKey(assignment.Partition)
	if s.next[key] >= len(s.queues[key]) {
		return Delivery{}, ErrNoMessage
	}
	delivery := s.queues[key][s.next[key]]
	s.next[key]++
	return delivery, nil
}

func (s *fakeSource) Validate(_ context.Context, delivery Delivery) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stale[delivery.Assignment.ID] {
		return ErrStaleAssignment
	}
	return nil
}

func (s *fakeSource) Commit(_ context.Context, delivery Delivery) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stale[delivery.Assignment.ID] {
		return ErrStaleAssignment
	}
	if s.commitFailures > 0 {
		s.commitFailures--
		return errors.New("injected offset failure")
	}
	key := partitionKey(delivery.Position.Partition)
	s.committed[key]++
	s.commits = append(s.commits, delivery)
	return nil
}

func (s *fakeSource) Reset(_ context.Context, partition Partition) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := partitionKey(partition)
	s.next[key] = s.committed[key]
	s.resets++
	return nil
}

func consumerRouter(t *testing.T) *protocol.Router {
	t.Helper()
	router, err := protocol.NewRouter([]protocol.Target{{Source: "worker", EventType: "task.completed", Versions: []uint64{1}}})
	if err != nil {
		t.Fatal(err)
	}
	return router
}

func eventBody(t *testing.T, id string) []byte {
	t.Helper()
	raw := []byte(`{"event_id":"` + id + `","event_type":"task.completed","event_version":1,"source":"worker","subject_id":"task-9","correlation_id":"correlation-9","occurred_at":"2026-12-24T01:02:03Z","payload":{"done":true}}`)
	if _, err := protocol.Decode(raw); err != nil {
		t.Fatal(err)
	}
	return raw
}

func deliveryFor(t *testing.T, id string, partition Partition, offset uint64) Delivery {
	t.Helper()
	assignment := Assignment{ID: partitionKey(partition) + "/generation-1", Partition: partition}
	return Delivery{Assignment: assignment, Position: Position{Partition: partition, Offset: offset}, Body: eventBody(t, id)}
}

func testConfig() Config {
	return Config{Group: "group-a", MaxConcurrentPartitions: 2, MaxRetries: 2, RetryDelay: time.Millisecond, PollInterval: time.Millisecond, AssignmentRefresh: time.Millisecond}
}

func newTestConsumer(t *testing.T, cfg Config, source *fakeSource, repository *fakeRepository, transactor *fakeTransactor, handler Handler) *Consumer {
	t.Helper()
	if cfg.Group == "" {
		cfg = testConfig()
	}
	consumer, err := New(cfg, Dependencies{
		Source: source, Transactor: transactor, Router: consumerRouter(t), Handler: handler, Inbox: repository,
		Clock: func() time.Time { return time.Date(2026, 12, 24, 3, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		t.Fatal(err)
	}
	return consumer
}

func TestProcessCommitsOnlyAfterHandlerTransaction(t *testing.T) {
	source := newFakeSource()
	repository := newFakeRepository()
	transactor := &fakeTransactor{repository: repository}
	var calls int
	consumer := newTestConsumer(t, Config{}, source, repository, transactor, HandlerFunc(func(context.Context, *gorm.DB, protocol.Message) error { calls++; return nil }))
	partition := Partition{Stream: "worker", Topic: "task.completed", ID: 1}
	delivery := deliveryFor(t, "0198f3d2-45d2-7000-8000-000000000010", partition, 4)
	result, err := consumer.Process(context.Background(), delivery)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != OutcomeProcessed || calls != 1 || len(source.commits) != 1 {
		t.Fatalf("unexpected result %+v calls=%d commits=%d", result, calls, len(source.commits))
	}
	if source.commits[0].Position.Offset != 4 {
		t.Fatal("did not commit original position")
	}
	if _, ok := repository.records[claimKey("group-a", mustDecode(t, delivery.Body))]; !ok {
		t.Fatal("inbox claim not recorded")
	}
}

func TestProcessCommitFailureThenDuplicateSkipsHandler(t *testing.T) {
	source := newFakeSource()
	source.commitFailures = 1
	repository := newFakeRepository()
	transactor := &fakeTransactor{repository: repository}
	var calls int
	consumer := newTestConsumer(t, Config{}, source, repository, transactor, HandlerFunc(func(context.Context, *gorm.DB, protocol.Message) error { calls++; return nil }))
	delivery := deliveryFor(t, "0198f3d2-45d2-7000-8000-000000000011", Partition{Stream: "worker", Topic: "task.completed"}, 0)
	if _, err := consumer.Process(context.Background(), delivery); err == nil {
		t.Fatal("expected commit error")
	}
	result, err := consumer.Process(context.Background(), delivery)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != OutcomeDuplicate || calls != 1 {
		t.Fatalf("duplicate ran handler: %+v calls=%d", result, calls)
	}
}

func TestProcessConflictAndUnauthorizedNeverReachHandler(t *testing.T) {
	source := newFakeSource()
	repository := newFakeRepository()
	transactor := &fakeTransactor{repository: repository}
	var calls int
	consumer := newTestConsumer(t, Config{}, source, repository, transactor, HandlerFunc(func(context.Context, *gorm.DB, protocol.Message) error { calls++; return nil }))
	delivery := deliveryFor(t, "0198f3d2-45d2-7000-8000-000000000012", Partition{Stream: "worker", Topic: "task.completed"}, 0)
	if _, err := consumer.Process(context.Background(), delivery); err != nil {
		t.Fatal(err)
	}
	conflict := delivery
	conflict.Position.Offset = 1
	conflict.Body = []byte(strings.Replace(string(delivery.Body), `"done":true`, `"done":false`, 1))
	if _, err := consumer.Process(context.Background(), conflict); !errors.Is(err, ErrPartitionBlocked) {
		t.Fatalf("conflict not blocked: %v", err)
	}
	unauthorized := deliveryFor(t, "0198f3d2-45d2-7000-8000-000000000013", Partition{Stream: "worker", Topic: "task.completed"}, 2)
	unauthorized.Body = []byte(strings.Replace(string(unauthorized.Body), `"source":"worker"`, `"source":"other"`, 1))
	if _, err := consumer.Process(context.Background(), unauthorized); !errors.Is(err, ErrPartitionBlocked) {
		t.Fatalf("unauthorized not blocked: %v", err)
	}
	if calls != 1 {
		t.Fatalf("unauthorized/conflict reached handler %d times", calls)
	}
	if len(repository.quarantine) != 2 {
		t.Fatalf("quarantine count=%d", len(repository.quarantine))
	}
	if len(source.commits) != 1 {
		t.Fatal("blocked messages advanced offset")
	}
}

func TestProcessPermanentRollsBackBeforeQuarantine(t *testing.T) {
	source := newFakeSource()
	repository := newFakeRepository()
	transactor := &fakeTransactor{repository: repository}
	consumer := newTestConsumer(t, Config{}, source, repository, transactor, HandlerFunc(func(context.Context, *gorm.DB, protocol.Message) error {
		return Permanent(errors.New("bad business event"))
	}))
	delivery := deliveryFor(t, "0198f3d2-45d2-7000-8000-000000000014", Partition{Stream: "worker", Topic: "task.completed"}, 0)
	if _, err := consumer.Process(context.Background(), delivery); !errors.Is(err, ErrPartitionBlocked) {
		t.Fatalf("expected block, got %v", err)
	}
	if len(repository.records) != 0 {
		t.Fatal("permanent handler transaction did not roll back")
	}
	if len(repository.quarantine) != 1 || len(source.commits) != 0 {
		t.Fatal("permanent rejection not safely quarantined")
	}
}

func TestProcessCorruptCanQuarantineAndContinueWhenAuthorized(t *testing.T) {
	source := newFakeSource()
	repository := newFakeRepository()
	transactor := &fakeTransactor{repository: repository}
	cfg := testConfig()
	cfg.AllowSkip = true
	var calls int
	consumer := newTestConsumer(t, cfg, source, repository, transactor, HandlerFunc(func(context.Context, *gorm.DB, protocol.Message) error { calls++; return nil }))
	delivery := deliveryFor(t, "0198f3d2-45d2-7000-8000-000000000015", Partition{Stream: "worker", Topic: "task.completed"}, 8)
	delivery.Body = []byte(`{"corrupt":true}`)
	result, err := consumer.Process(context.Background(), delivery)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != OutcomeQuarantined || calls != 0 || len(source.commits) != 1 {
		t.Fatalf("unexpected corrupt result %+v", result)
	}
}

func TestProcessStaleAssignmentDoesNotHandleOrCommit(t *testing.T) {
	source := newFakeSource()
	repository := newFakeRepository()
	transactor := &fakeTransactor{repository: repository}
	var calls int
	consumer := newTestConsumer(t, Config{}, source, repository, transactor, HandlerFunc(func(context.Context, *gorm.DB, protocol.Message) error { calls++; return nil }))
	delivery := deliveryFor(t, "0198f3d2-45d2-7000-8000-000000000016", Partition{Stream: "worker", Topic: "task.completed"}, 0)
	source.stale[delivery.Assignment.ID] = true
	if _, err := consumer.Process(context.Background(), delivery); !errors.Is(err, ErrStaleAssignment) {
		t.Fatalf("expected stale error, got %v", err)
	}
	if calls != 0 || len(source.commits) != 0 {
		t.Fatal("stale assignment made progress")
	}
}

func TestRunPreservesPartitionOrderAndBoundedParallelism(t *testing.T) {
	source := newFakeSource()
	repository := newFakeRepository()
	transactor := &fakeTransactor{repository: repository, concurrent: true}
	partitions := []Partition{{Stream: "worker", Topic: "task.completed", ID: 0}, {Stream: "worker", Topic: "task.completed", ID: 1}}
	for p, partition := range partitions {
		source.assignments = append(source.assignments, Assignment{ID: partitionKey(partition) + "/generation-1", Partition: partition})
		for i := 0; i < 3; i++ {
			id := fmt.Sprintf("0198f3d2-45d2-7000-8000-%012d", p*3+i+20)
			source.queues[partitionKey(partition)] = append(source.queues[partitionKey(partition)], deliveryFor(t, id, partition, uint64(i)))
		}
	}
	var mu sync.Mutex
	active := map[string]int{}
	maxActive, total := 0, 0
	done := make(chan struct{})
	var once sync.Once
	handler := HandlerFunc(func(ctx context.Context, _ *gorm.DB, message protocol.Message) error {
		key := message.Envelope.SubjectID
		mu.Lock()
		active[key]++
		if active[key] != 1 {
			t.Error("same partition handled concurrently")
		}
		totalActive := 0
		for _, count := range active {
			totalActive += count
		}
		if totalActive > maxActive {
			maxActive = totalActive
		}
		mu.Unlock()
		time.Sleep(2 * time.Millisecond)
		mu.Lock()
		active[key]--
		total++
		if total == 6 {
			once.Do(func() { close(done) })
		}
		mu.Unlock()
		return nil
	})
	// Subject IDs are the partition key; assign each event to its source partition's subject.
	for p, partition := range partitions {
		for i := range source.queues[partitionKey(partition)] {
			d := &source.queues[partitionKey(partition)][i]
			d.Body = []byte(strings.Replace(string(d.Body), `"subject_id":"task-9"`, fmt.Sprintf(`"subject_id":"partition-%d"`, p), 1))
		}
	}
	consumer := newTestConsumer(t, Config{}, source, repository, transactor, handler)
	ctx, cancel := context.WithCancel(context.Background())
	go func() { <-done; cancel() }()
	if err := consumer.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error=%v", err)
	}
	if total != 6 || maxActive < 2 || maxActive > 2 {
		t.Fatalf("total=%d maxActive=%d", total, maxActive)
	}
	for _, partition := range partitions {
		var offsets []uint64
		for _, commit := range source.commits {
			if commit.Position.Partition.ID == partition.ID {
				offsets = append(offsets, commit.Position.Offset)
			}
		}
		if len(offsets) != 3 || offsets[0] != 0 || offsets[1] != 1 || offsets[2] != 2 {
			t.Fatalf("partition %d commit offsets=%v", partition.ID, offsets)
		}
	}
}

func TestRunRetryResetsPrefetchedPosition(t *testing.T) {
	source := newFakeSource()
	repository := newFakeRepository()
	transactor := &fakeTransactor{repository: repository}
	partition := Partition{Stream: "worker", Topic: "task.completed"}
	source.assignments = []Assignment{{ID: partitionKey(partition) + "/generation-1", Partition: partition}}
	first := deliveryFor(t, "0198f3d2-45d2-7000-8000-000000000030", partition, 0)
	second := deliveryFor(t, "0198f3d2-45d2-7000-8000-000000000031", partition, 1)
	source.queues[partitionKey(partition)] = []Delivery{first, second}
	var firstCalls, secondCalls int
	done := make(chan struct{})
	handler := HandlerFunc(func(_ context.Context, _ *gorm.DB, message protocol.Message) error {
		switch message.Envelope.EventID {
		case firstMessageID(t, first):
			firstCalls++
			if firstCalls == 1 {
				return errors.New("temporary")
			}
		case firstMessageID(t, second):
			secondCalls++
			close(done)
		}
		return nil
	})
	consumer := newTestConsumer(t, Config{}, source, repository, transactor, handler)
	ctx, cancel := context.WithCancel(context.Background())
	go func() { <-done; cancel() }()
	if err := consumer.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error=%v", err)
	}
	if firstCalls != 2 || secondCalls != 1 || source.resets == 0 {
		t.Fatalf("first=%d second=%d resets=%d", firstCalls, secondCalls, source.resets)
	}
	if len(source.commits) != 2 || source.commits[0].Position.Offset != 0 || source.commits[1].Position.Offset != 1 {
		t.Fatalf("commit order=%+v", source.commits)
	}
}

func TestValidateReplayRejectsRetentionWindow(t *testing.T) {
	base := ReplayRequest{Group: "g", Operator: "op", Reason: "r", RequestedOffset: 5, OldestOffset: 10}
	if err := validateReplay(base); !errors.Is(err, ErrRetentionWindow) {
		t.Fatalf("expected retention window error, got %v", err)
	}
	base.RequestedOffset = 10
	if err := validateReplay(base); err != nil {
		t.Fatalf("boundary offset rejected: %v", err)
	}
	base.RequestedOffset = 11
	if err := validateReplay(base); err != nil {
		t.Fatalf("in-window offset rejected: %v", err)
	}
}

func TestValidateRecoveryRequiresOperator(t *testing.T) {
	if err := validateReplay(ReplayRequest{Group: "g", RequestedOffset: 1, OldestOffset: 0}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("missing operator/reason accepted: %v", err)
	}
	if err := validateRepair(RepairRequest{Group: "g"}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("missing operator/reason accepted: %v", err)
	}
}

func firstMessageID(t *testing.T, delivery Delivery) string {
	return mustDecode(t, delivery.Body).Envelope.EventID
}

func mustDecode(t *testing.T, raw []byte) protocol.Message {
	t.Helper()
	message, err := protocol.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	return message
}
