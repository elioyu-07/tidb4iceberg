// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");

package scanapi

import (
	"errors"
	"fmt"
	"time"
)

const (
	DeleteModeNone     = "none"
	DeleteModePosition = "position"
	DeleteModeEquality = "equality"
)

var (
	ErrUnsupportedDeleteMode  = errors.New("unsupported external delete mode")
	ErrSchemaIdentityMismatch = errors.New("external schema identity does not match the bound snapshot")
	ErrTimezoneRequired       = errors.New("external timestamp scan requires an explicit timezone")
)

// SemanticPolicy is the provider-neutral portion of delete and schema
// semantics. The format adapter owns translating its payload into these
// declared modes.
type SemanticPolicy struct {
	DeleteMode        string
	SchemaEvolution   bool
	BoundSchemaID     string
	ProjectedSchemaID string
	UsesTimestamps    bool
	Timezone          *time.Location
}

func (p SemanticPolicy) Validate() error {
	switch p.DeleteMode {
	case DeleteModeNone, DeleteModePosition, DeleteModeEquality:
	default:
		return fmt.Errorf("%w: %s", ErrUnsupportedDeleteMode, p.DeleteMode)
	}
	if p.BoundSchemaID == "" || p.ProjectedSchemaID == "" {
		return ErrSchemaIdentityMismatch
	}
	if !p.SchemaEvolution && p.BoundSchemaID != p.ProjectedSchemaID {
		return ErrSchemaIdentityMismatch
	}
	if p.UsesTimestamps && p.Timezone == nil {
		return ErrTimezoneRequired
	}
	return nil
}
