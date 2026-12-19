// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");

package scanapi

import (
	"context"
	"errors"
	"testing"
)

func taskDescriptor() ExternalScanDescriptor {
	return ExternalScanDescriptor{
		ProtocolVersion:   DescriptorVersion,
		QueryID:           "q1",
		FragmentID:        "f1",
		Binding:           ExternalSnapshotBinding{Format: ExternalTableFormat{Kind: "iceberg", AdapterVersion: "v1"}, TableIdentity: "table", VersionIdentity: "snapshot-1", SchemaIdentity: "schema-1", ConsistencyMode: "snapshot_at_start"},
		StorageProfileRef: "profile-1",
		Splits: []ExternalScanSplit{
			{ID: "s1", FileURI: "s3://bucket/one.parquet", FileFormat: "parquet"},
			{ID: "s2", FileURI: "s3://bucket/two.parquet", FileFormat: "parquet"},
		},
	}
}

func TestMPPQueryTaskRetryDiscardsStagedOutput(t *testing.T) {
	task, err := NewMPPQueryTask(taskDescriptor(), 1)
	if err != nil {
		t.Fatal(err)
	}
	attempt, err := task.ClaimSplit("s1", "worker-a")
	if err != nil {
		t.Fatal(err)
	}
	if err := task.StageRows(attempt, 9); err != nil {
		t.Fatal(err)
	}
	if err := task.FailSplit(attempt, true); err != nil {
		t.Fatal(err)
	}
	replay, err := task.ClaimSplit("s1", "worker-b")
	if err != nil {
		t.Fatal(err)
	}
	if replay.Attempt != attempt.Attempt+1 {
		t.Fatalf("attempt = %d, want %d", replay.Attempt, attempt.Attempt+1)
	}
	if err := task.StageRows(replay, 4); err != nil {
		t.Fatal(err)
	}
	if err := task.CompleteSplit(replay); err != nil {
		t.Fatal(err)
	}
	other, err := task.ClaimSplit("s2", "worker-a")
	if err != nil {
		t.Fatal(err)
	}
	if err := task.StageRows(other, 3); err != nil {
		t.Fatal(err)
	}
	if err := task.CompleteSplit(other); err != nil {
		t.Fatal(err)
	}
	rows, err := task.ResultRows()
	if err != nil {
		t.Fatal(err)
	}
	if rows != 7 {
		t.Fatalf("rows = %d, want 7", rows)
	}
}

func TestMPPQueryTaskRejectsLateAndDuplicateResults(t *testing.T) {
	task, err := NewMPPQueryTask(taskDescriptor(), 0)
	if err != nil {
		t.Fatal(err)
	}
	attempt, err := task.ClaimSplit("s1", "worker-a")
	if err != nil {
		t.Fatal(err)
	}
	if err := task.StageRows(attempt, 2); err != nil {
		t.Fatal(err)
	}
	if err := task.CompleteSplit(attempt); err != nil {
		t.Fatal(err)
	}
	if err := task.CompleteSplit(attempt); err != nil {
		t.Fatal(err)
	}
	late := attempt
	late.Attempt++
	if !errors.Is(task.StageRows(late, 1), ErrOverlappingResult) && !errors.Is(task.StageRows(late, 1), ErrStaleAttempt) {
		t.Fatalf("late result was accepted: %v", task.StageRows(late, 1))
	}
}

func TestMPPQueryTaskCancellationPropagatesAndDiscards(t *testing.T) {
	task, err := NewMPPQueryTask(taskDescriptor(), 2)
	if err != nil {
		t.Fatal(err)
	}
	attempt, err := task.ClaimSplit("s1", "worker-a")
	if err != nil {
		t.Fatal(err)
	}
	if err := task.StageRows(attempt, 10); err != nil {
		t.Fatal(err)
	}
	var cancelled []SplitAttempt
	task.CancelRemote = func(a SplitAttempt) { cancelled = append(cancelled, a) }
	task.Cancel()
	if task.State != TaskCancelled {
		t.Fatalf("state = %s, want cancelled", task.State)
	}
	if len(cancelled) != 1 || cancelled[0] != attempt {
		t.Fatalf("cancelled = %#v, want %#v", cancelled, attempt)
	}
	if _, err := task.ResultRows(); !errors.Is(err, ErrIncompleteTask) {
		t.Fatalf("result after cancel = %v", err)
	}
	if err := task.RunUntilCancelled(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestMPPQueryTaskFallbackCannotConcatenateCommittedRows(t *testing.T) {
	task, err := NewMPPQueryTask(taskDescriptor(), 0)
	if err != nil {
		t.Fatal(err)
	}
	attempt, err := task.ClaimSplit("s1", "worker-a")
	if err != nil {
		t.Fatal(err)
	}
	if err := task.StageRows(attempt, 2); err != nil {
		t.Fatal(err)
	}
	if err := task.CompleteSplit(attempt); err != nil {
		t.Fatal(err)
	}
	if err := task.MarkFallback(); err != nil {
		t.Fatal(err)
	}
	if !task.FallbackRequired() {
		t.Fatal("fallback state was not recorded")
	}
	if err := task.MarkFallback(); err != nil {
		t.Fatal(err)
	}
	if err := task.CompleteSplit(attempt); err == nil {
		t.Fatal("expected completed split to reject fallback replay")
	}
}

func TestMPPQueryTaskEnforcesResourceLimits(t *testing.T) {
	descriptor := taskDescriptor()
	descriptor.ResourceLimits = ExternalResourceLimits{MaxBytes: 10, MaxRequests: 1, MaxMemoryBytes: 8}
	task, err := NewMPPQueryTask(descriptor, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := task.Reserve(10, 1, 8); err != nil {
		t.Fatal(err)
	}
	if err := task.Reserve(1, 0, 0); !errors.Is(err, ErrResourceLimit) {
		t.Fatalf("expected byte limit, got %v", err)
	}
	if got := task.Usage(); got.Bytes != 10 || got.Requests != 1 || got.Memory != 8 {
		t.Fatalf("unexpected resource usage: %#v", got)
	}
}
