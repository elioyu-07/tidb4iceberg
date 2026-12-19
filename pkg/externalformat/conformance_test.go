// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");

package externalformat

import (
	"context"
	"errors"
	"testing"

	"github.com/pingcap/tidb/pkg/externaltable/scanapi"
)

type conformanceAdapter struct{ kind string }

func (a conformanceAdapter) Capability() FormatAdapterCapability {
	return FormatAdapterCapability{
		FormatKind:          a.kind,
		FormatVersion:       "v1",
		SupportedSemantics:  []string{"scan", "schema_evolution"},
		TranslationFeatures: []string{"predicate"},
		FallbackKind:        a.kind + "-fallback",
	}
}

func (a conformanceAdapter) Bind(context.Context, string, string, string, string) (scanapi.ExternalSnapshotBinding, error) {
	return scanapi.ExternalSnapshotBinding{
		Format:          scanapi.ExternalTableFormat{Kind: a.kind, AdapterVersion: "v1", CapabilityNamespace: a.kind + ".v1"},
		TableIdentity:   "conformance.table",
		VersionIdentity: "version-1",
		SchemaIdentity:  "schema-1",
		ConsistencyMode: scanapi.ConsistencySnapshotAtStart,
	}, nil
}

func (a conformanceAdapter) BuildDescriptor(binding scanapi.ExternalSnapshotBinding, queryID, fragmentID string, columns []scanapi.ExternalProjectedColumn, splits []scanapi.ExternalScanSplit, limits scanapi.ExternalResourceLimits) (scanapi.ExternalScanDescriptor, error) {
	return scanapi.ExternalScanDescriptor{
		ProtocolVersion:   scanapi.DescriptorVersion,
		QueryID:           queryID,
		FragmentID:        fragmentID,
		Binding:           binding,
		ProjectedColumns:  columns,
		Splits:            splits,
		StorageProfileRef: "conformance-profile",
		ResourceLimits:    limits,
	}, nil
}

func TestSecondFormatConformanceUsesGenericEnvelope(t *testing.T) {
	registry := NewRegistry()
	adapter := conformanceAdapter{kind: "test-format"}
	if err := registry.Register(adapter); err != nil {
		t.Fatal(err)
	}
	if err := registry.Register(adapter); !errors.Is(err, ErrDuplicateAdapter) {
		t.Fatalf("duplicate adapter registration = %v", err)
	}
	bound, err := adapter.Bind(context.Background(), "table", "version", "schema", scanapi.ConsistencySnapshotAtStart)
	if err != nil {
		t.Fatal(err)
	}
	descriptor, err := DescriptorFromAdapter(adapter, bound, "q", "f", nil, []scanapi.ExternalScanSplit{{ID: "split", FileURI: "s3://bucket/file.parquet", FileFormat: "parquet"}}, scanapi.ExternalResourceLimits{})
	if err != nil {
		t.Fatal(err)
	}
	if descriptor.Binding.Format.Kind != "test-format" || descriptor.ProtocolVersion != scanapi.DescriptorVersion {
		t.Fatalf("unexpected generic descriptor: %#v", descriptor)
	}
	if _, err := registry.Get("iceberg"); !errors.Is(err, ErrUnknownAdapter) {
		t.Fatalf("unknown adapter lookup = %v", err)
	}
}
