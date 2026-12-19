// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");

package scanapi

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// TaskState is the coordinator-visible lifecycle of one external scan.
type TaskState string

const (
	TaskPlanned    TaskState = "planned"
	TaskDispatched TaskState = "dispatched"
	TaskRunning    TaskState = "running"
	TaskRetrying   TaskState = "retrying"
	TaskSucceeded  TaskState = "succeeded"
	TaskFallback   TaskState = "fallback"
	TaskCancelled  TaskState = "cancelled"
	TaskFailed     TaskState = "failed"
)

// SplitState is the state of one replayable split. A split becomes visible to
// the caller only after its attempt is committed.
type SplitState string

const (
	SplitPending   SplitState = "pending"
	SplitRunning   SplitState = "running"
	SplitCompleted SplitState = "completed"
	SplitFailed    SplitState = "failed"
	SplitCancelled SplitState = "cancelled"
)

var (
	ErrUnknownSplit      = errors.New("unknown external scan split")
	ErrStaleAttempt      = errors.New("external scan split attempt is stale")
	ErrSplitAlreadyDone  = errors.New("external scan split is already complete")
	ErrTaskTerminal      = errors.New("external scan task is terminal")
	ErrRetryLimit        = errors.New("external scan split retry limit exhausted")
	ErrOverlappingResult = errors.New("external scan result overlaps a committed split")
	ErrIncompleteTask    = errors.New("external scan task has incomplete splits")
	ErrResourceLimit     = errors.New("external scan resource limit exceeded")
)

type splitExecution struct {
	split   ExternalScanSplit
	state   SplitState
	worker  string
	attempt uint64
	staged  uint64
	rows    uint64
}

// SplitAttempt identifies an ownership lease. The attempt must be supplied to
// every result or failure call, which prevents late workers from committing a
// replayed split.
type SplitAttempt struct {
	SplitID string
	Worker  string
	Attempt uint64
}

// ExternalResourceUsage is coordinator-side accounting for one task.
type ExternalResourceUsage struct {
	Bytes    uint64
	Requests uint64
	Memory   uint64
}

// MPPQueryTask is a concurrency-safe lifecycle for replayable external work.
// It is deliberately provider-neutral and keeps no object-store or SDK state.
type MPPQueryTask struct {
	mu           sync.Mutex
	Descriptor   ExternalScanDescriptor
	State        TaskState
	RetryLimit   uint32
	CancelRemote func(SplitAttempt)
	splits       map[string]*splitExecution
	committed    map[string]uint64
	rows         uint64
	usage        ExternalResourceUsage
}

// NewMPPQueryTask validates the immutable descriptor and initializes one
// pending split per descriptor split.
func NewMPPQueryTask(descriptor ExternalScanDescriptor, retryLimit uint32) (*MPPQueryTask, error) {
	if err := descriptor.Validate(); err != nil {
		return nil, err
	}
	t := &MPPQueryTask{
		Descriptor: descriptor,
		State:      TaskPlanned,
		RetryLimit: retryLimit,
		splits:     make(map[string]*splitExecution, len(descriptor.Splits)),
		committed:  make(map[string]uint64, len(descriptor.Splits)),
	}
	for _, split := range descriptor.Splits {
		if _, exists := t.splits[split.ID]; exists {
			return nil, fmt.Errorf("duplicate split id %q", split.ID)
		}
		t.splits[split.ID] = &splitExecution{split: split, state: SplitPending}
	}
	return t, nil
}

// Reserve charges bounded work before a worker request starts. A zero limit
// means that dimension is unspecified by the descriptor.
func (t *MPPQueryTask) Reserve(bytes, requests, memory uint64) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	limits := t.Descriptor.ResourceLimits
	if limits.MaxBytes != 0 && t.usage.Bytes+bytes > limits.MaxBytes {
		return ErrResourceLimit
	}
	if limits.MaxRequests != 0 && t.usage.Requests+requests > limits.MaxRequests {
		return ErrResourceLimit
	}
	if limits.MaxMemoryBytes != 0 && t.usage.Memory+memory > limits.MaxMemoryBytes {
		return ErrResourceLimit
	}
	t.usage.Bytes += bytes
	t.usage.Requests += requests
	t.usage.Memory += memory
	return nil
}

func (t *MPPQueryTask) Usage() ExternalResourceUsage {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.usage
}

// ClaimSplit transfers ownership to a worker and increments the attempt on
// every replay. A completed split can never be claimed again.
func (t *MPPQueryTask) ClaimSplit(splitID, worker string) (SplitAttempt, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if terminal(t.State) {
		return SplitAttempt{}, ErrTaskTerminal
	}
	s, ok := t.splits[splitID]
	if !ok {
		return SplitAttempt{}, ErrUnknownSplit
	}
	if s.state == SplitCompleted {
		return SplitAttempt{}, ErrSplitAlreadyDone
	}
	if worker == "" {
		return SplitAttempt{}, errors.New("external scan worker is empty")
	}
	s.attempt++
	s.worker = worker
	s.state = SplitRunning
	s.staged = 0
	t.State = TaskRunning
	return SplitAttempt{SplitID: splitID, Worker: worker, Attempt: s.attempt}, nil
}

// StageRows records output in the attempt-local buffer. Staged rows are
// discarded on failure, cancellation, or retry and are committed only once.
func (t *MPPQueryTask) StageRows(attempt SplitAttempt, rows uint64) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	s, err := t.activeAttempt(attempt)
	if err != nil {
		return err
	}
	s.staged += rows
	return nil
}

// CompleteSplit atomically publishes the staged rows. Repeated completion of
// the same attempt is idempotent and never duplicates output.
func (t *MPPQueryTask) CompleteSplit(attempt SplitAttempt) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.State == TaskFallback {
		return ErrOverlappingResult
	}
	s, ok := t.splits[attempt.SplitID]
	if !ok {
		return ErrUnknownSplit
	}
	if s.state == SplitCompleted {
		if t.committed[attempt.SplitID] == attempt.Attempt {
			return nil
		}
		return ErrOverlappingResult
	}
	if s.state != SplitRunning || s.attempt != attempt.Attempt || s.worker != attempt.Worker {
		return ErrStaleAttempt
	}
	s.rows = s.staged
	s.staged = 0
	s.state = SplitCompleted
	t.committed[attempt.SplitID] = attempt.Attempt
	t.rows += s.rows
	if t.allCompleted() {
		t.State = TaskSucceeded
	}
	return nil
}

// FailSplit discards output staged by the failed attempt. retryable failures
// leave the split pending for replay. A non-retryable failure is terminal.
func (t *MPPQueryTask) FailSplit(attempt SplitAttempt, retryable bool) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	s, err := t.activeAttempt(attempt)
	if err != nil {
		return err
	}
	s.staged = 0
	if !retryable {
		s.state = SplitFailed
		t.State = TaskFailed
		return nil
	}
	if attempt.Attempt > uint64(t.RetryLimit) {
		s.state = SplitFailed
		t.State = TaskFailed
		return ErrRetryLimit
	}
	s.state = SplitPending
	t.State = TaskRetrying
	return nil
}

// Cancel marks every descendant terminal and invokes the remote cancellation
// hook exactly once per running attempt.
func (t *MPPQueryTask) Cancel() {
	t.mu.Lock()
	if terminal(t.State) {
		t.mu.Unlock()
		return
	}
	var running []SplitAttempt
	for _, s := range t.splits {
		if s.state == SplitRunning {
			running = append(running, SplitAttempt{SplitID: s.split.ID, Worker: s.worker, Attempt: s.attempt})
		}
		s.staged = 0
		if s.state != SplitCompleted {
			s.state = SplitCancelled
		}
	}
	t.State = TaskCancelled
	hook := t.CancelRemote
	t.mu.Unlock()
	if hook != nil {
		for _, attempt := range running {
			hook(attempt)
		}
	}
}

// ResultRows returns committed rows only. It rejects a task whose split set is
// incomplete, which prevents a caller from accidentally returning partial data.
func (t *MPPQueryTask) ResultRows() (uint64, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.State != TaskSucceeded {
		return 0, ErrIncompleteTask
	}
	return t.rows, nil
}

// FallbackRequired reports whether a complete replay through the baseline
// reader is required. A caller must discard any uncommitted remote output.
func (t *MPPQueryTask) FallbackRequired() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.State == TaskFallback || t.State == TaskFailed
}

// MarkFallback transitions to a replay-only fallback state. It is forbidden
// after a successful commit because concatenating fallback output would
// duplicate rows.
func (t *MPPQueryTask) MarkFallback() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.State == TaskSucceeded {
		return ErrOverlappingResult
	}
	if t.State == TaskCancelled {
		return ErrTaskTerminal
	}
	t.State = TaskFallback
	for _, s := range t.splits {
		if s.state != SplitCompleted {
			s.staged = 0
		}
	}
	return nil
}

// RunUntilCancelled is a small helper for callers that own a remote worker.
// It makes cancellation observable without coupling the scan API to a worker
// implementation.
func (t *MPPQueryTask) RunUntilCancelled(ctx context.Context) error {
	select {
	case <-ctx.Done():
		t.Cancel()
		return ctx.Err()
	default:
		return nil
	}
}

func (t *MPPQueryTask) activeAttempt(attempt SplitAttempt) (*splitExecution, error) {
	if terminal(t.State) {
		return nil, ErrTaskTerminal
	}
	s, ok := t.splits[attempt.SplitID]
	if !ok {
		return nil, ErrUnknownSplit
	}
	if s.state != SplitRunning || s.attempt != attempt.Attempt || s.worker != attempt.Worker {
		return nil, ErrStaleAttempt
	}
	return s, nil
}

func (t *MPPQueryTask) allCompleted() bool {
	for _, s := range t.splits {
		if s.state != SplitCompleted {
			return false
		}
	}
	return true
}

func terminal(state TaskState) bool {
	return state == TaskSucceeded || state == TaskCancelled || state == TaskFailed
}
