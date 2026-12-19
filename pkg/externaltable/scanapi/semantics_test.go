// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");

package scanapi

import (
	"errors"
	"testing"
	"time"
)

func TestSemanticPolicyValidatesDeleteSchemaAndTimezone(t *testing.T) {
	policy := SemanticPolicy{DeleteMode: DeleteModeEquality, BoundSchemaID: "schema-1", ProjectedSchemaID: "schema-2", SchemaEvolution: true, Timezone: time.UTC}
	if err := policy.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestSemanticPolicyRejectsSchemaChangeWithoutEvolution(t *testing.T) {
	policy := SemanticPolicy{DeleteMode: DeleteModePosition, BoundSchemaID: "schema-1", ProjectedSchemaID: "schema-2", Timezone: time.UTC}
	if !errors.Is(policy.Validate(), ErrSchemaIdentityMismatch) {
		t.Fatalf("expected schema mismatch, got %v", policy.Validate())
	}
}

func TestSemanticPolicyRequiresTimezone(t *testing.T) {
	policy := SemanticPolicy{DeleteMode: DeleteModeNone, BoundSchemaID: "schema-1", ProjectedSchemaID: "schema-1", UsesTimestamps: true}
	if !errors.Is(policy.Validate(), ErrTimezoneRequired) {
		t.Fatalf("expected timezone requirement, got %v", policy.Validate())
	}
}

func TestSemanticPolicyAllowsNonTemporalScanWithoutTimezone(t *testing.T) {
	policy := SemanticPolicy{DeleteMode: DeleteModeNone, BoundSchemaID: "schema-1", ProjectedSchemaID: "schema-1"}
	if err := policy.Validate(); err != nil {
		t.Fatal(err)
	}
}
