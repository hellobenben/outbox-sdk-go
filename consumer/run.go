package consumer

import (
	"context"
	"errors"
	"fmt"
	"time"
)

type worker struct {
	assignment Assignment
	cancel     context.CancelFunc
	done       chan struct{}
}

type blockedNotice struct {
	assignment Assignment
}

// Run owns one sequential worker per assigned partition and bounds the number
// of active partitions. A failed partition resets from durable progress; other
// partitions continue. A blocked partition is restarted only by a new assignment
// generation or by restarting the consumer after controlled repair.
func (c *Consumer) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	workers := map[string]*worker{}
	blocked := map[string]string{}
	blockedCh := make(chan blockedNotice, c.config.MaxConcurrentPartitions)
	ticker := time.NewTicker(c.config.AssignmentRefresh)
	defer ticker.Stop()

	stopAll := func() {
		for _, current := range workers {
			current.cancel()
		}
		for _, current := range workers {
			<-current.done
		}
	}
	defer stopAll()

	refresh := func() {
		assignments, err := c.source.Assignments(ctx)
		if err != nil {
			return
		}
		for key, current := range workers {
			select {
			case <-current.done:
				delete(workers, key)
			default:
			}
		}
		seen := map[string]bool{}
		for _, assignment := range assignments {
			key := partitionKeyOf(assignment.Partition)
			seen[key] = true
			if blocked[key] != "" && blocked[key] != assignment.ID {
				delete(blocked, key)
			}
			if current, ok := workers[key]; ok && current.assignment.ID != assignment.ID {
				current.cancel()
			}
		}
		for key, current := range workers {
			if !seen[key] {
				current.cancel()
			}
		}
		for _, assignment := range assignments {
			key := partitionKeyOf(assignment.Partition)
			if len(workers) >= c.config.MaxConcurrentPartitions {
				break
			}
			if _, running := workers[key]; running || blocked[key] != "" {
				continue
			}
			workerCtx, workerCancel := context.WithCancel(ctx)
			current := &worker{assignment: assignment, cancel: workerCancel, done: make(chan struct{})}
			workers[key] = current
			go func() {
				defer close(current.done)
				c.runPartition(workerCtx, assignment, blockedCh)
			}()
		}
	}

	refresh()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case notice := <-blockedCh:
			blocked[partitionKeyOf(notice.assignment.Partition)] = notice.assignment.ID
		case <-ticker.C:
			refresh()
		}
	}
}

func (c *Consumer) runPartition(ctx context.Context, assignment Assignment, blockedCh chan<- blockedNotice) {
	attempts := 0
	block := func() { blockedCh <- blockedNotice{assignment: assignment} }
	for {
		if ctx.Err() != nil {
			return
		}
		delivery, err := c.source.Poll(ctx, assignment)
		if errors.Is(err, ErrNoMessage) {
			if !sleep(ctx, c.config.PollInterval) {
				return
			}
			continue
		}
		if err != nil {
			if !sleep(ctx, c.config.RetryDelay) {
				return
			}
			continue
		}
		_, err = c.Process(ctx, delivery)
		if err == nil {
			attempts = 0
			continue
		}
		if errors.Is(err, ErrStaleAssignment) {
			_ = c.source.Reset(ctx, assignment.Partition)
			return
		}
		if resetErr := c.source.Reset(ctx, assignment.Partition); resetErr != nil {
			block()
			return
		}
		if errors.Is(err, ErrPartitionBlocked) {
			block()
			return
		}
		attempts++
		if attempts > c.config.MaxRetries {
			block()
			return
		}
		if !sleep(ctx, c.config.RetryDelay) {
			return
		}
	}
}

func partitionKeyOf(partition Partition) string {
	return fmt.Sprintf("%s\x00%s\x00%d", partition.Stream, partition.Topic, partition.ID)
}

func sleep(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
