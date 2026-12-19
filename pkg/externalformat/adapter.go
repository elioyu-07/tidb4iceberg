// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");

// Package externalformat owns provider registration. Generic planner and task
// code depend only on this interface and scanapi's format-neutral envelope.
package externalformat

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/pingcap/tidb/pkg/externaltable/scanapi"
)

var (
	ErrDuplicateAdapter = errors.New("external format adapter already registered")
	ErrUnknownAdapter   = errors.New("external format adapter is not registered")
)

// FormatAdapterCapability advertises semantics owned by a provider adapter.
// The shared scheduler interprets only these names and never provider payloads.
type FormatAdapterCapability struct {
	FormatKind          string
	FormatVersion       string
	SupportedSemantics  []string
	TranslationFeatures []string
	FallbackKind        string
}

// Adapter resolves a bound version and translates provider metadata into the
// shared descriptor. Credentials remain in the adapter's configured storage
// profile and are referenced by name only.
type Adapter interface {
	Capability() FormatAdapterCapability
	Bind(ctx context.Context, tableIdentity, versionIdentity, schemaIdentity string, mode string) (scanapi.ExternalSnapshotBinding, error)
	BuildDescriptor(scanapi.ExternalSnapshotBinding, string, string, []scanapi.ExternalProjectedColumn, []scanapi.ExternalScanSplit, scanapi.ExternalResourceLimits) (scanapi.ExternalScanDescriptor, error)
}

// Registry is safe for concurrent reads during planning and rejects accidental
// replacement of a provider implementation at runtime.
type Registry struct {
	mu       sync.RWMutex
	adapters map[string]Adapter
}

func NewRegistry() *Registry {
	return &Registry{adapters: make(map[string]Adapter)}
}

func (r *Registry) Register(adapter Adapter) error {
	if adapter == nil || adapter.Capability().FormatKind == "" {
		return fmt.Errorf("%w: empty format kind", ErrUnknownAdapter)
	}
	kind := adapter.Capability().FormatKind
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.adapters[kind]; exists {
		return fmt.Errorf("%w: %s", ErrDuplicateAdapter, kind)
	}
	r.adapters[kind] = adapter
	return nil
}

func (r *Registry) Get(kind string) (Adapter, error) {
	r.mu.RLock()
	adapter, ok := r.adapters[kind]
	r.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrUnknownAdapter, kind)
	}
	return adapter, nil
}

// DescriptorFromAdapter centralizes the shared validation gate. Provider
// adapters cannot bypass capability checks by constructing an unvalidated
// descriptor.
func DescriptorFromAdapter(adapter Adapter, binding scanapi.ExternalSnapshotBinding, queryID, fragmentID string, columns []scanapi.ExternalProjectedColumn, splits []scanapi.ExternalScanSplit, limits scanapi.ExternalResourceLimits) (scanapi.ExternalScanDescriptor, error) {
	descriptor, err := adapter.BuildDescriptor(binding, queryID, fragmentID, columns, splits, limits)
	if err != nil {
		return scanapi.ExternalScanDescriptor{}, err
	}
	if descriptor.Binding.Format.Kind != adapter.Capability().FormatKind {
		return scanapi.ExternalScanDescriptor{}, fmt.Errorf("adapter format %q does not match descriptor format %q", adapter.Capability().FormatKind, descriptor.Binding.Format.Kind)
	}
	if err := descriptor.Validate(); err != nil {
		return scanapi.ExternalScanDescriptor{}, err
	}
	return descriptor, nil
}
