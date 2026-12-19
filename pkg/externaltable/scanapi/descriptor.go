// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package scanapi

import (
	"errors"
	"strings"
)

// DescriptorVersion is the first format-neutral ExternalScan contract version.
const DescriptorVersion uint32 = 1

var (
	ErrInvalidDescriptor      = errors.New("invalid external scan descriptor")
	ErrUnsupportedDescriptor  = errors.New("unsupported external scan descriptor version")
	ErrMissingExternalFormat  = errors.New("external scan descriptor has no format")
	ErrMissingStorageProfile  = errors.New("external scan descriptor has no storage profile reference")
	ErrCredentialInDescriptor = errors.New("external scan descriptor contains credential material")
)

// ExternalTableFormat identifies a provider adapter without exposing its SDK
// types to planner or executor packages.
type ExternalTableFormat struct {
	Kind                string
	AdapterVersion      string
	CapabilityNamespace string
}

// ExternalSnapshotBinding is immutable across all splits in one statement.
type ExternalSnapshotBinding struct {
	Format          ExternalTableFormat
	TableIdentity   string
	VersionIdentity string
	SchemaIdentity  string
	FormatPayload   []byte
	ConsistencyMode string
	TiKVReadTS      uint64
	CDCWatermark    []byte
}

// ExternalScanSplit is a replayable unit of external work. FormatPayload is
// interpreted only by the matching adapter.
type ExternalScanSplit struct {
	ID              string
	FileURI         string
	FileFormat      string
	ByteStart       uint64
	ByteLength      uint64
	RowGroupIDs     []uint32
	FileSizeBytes   uint64
	RecordCount     uint64
	PartitionValues []byte
	OwnerAttempt    uint64
	FormatPayload   []byte
}

// ExternalResourceLimits bounds work independently of the provider.
type ExternalResourceLimits struct {
	MaxBytes            uint64
	MaxRequests         uint64
	MaxMemoryBytes      uint64
	DeadlineUnixMillis  uint64
	MaxConcurrentSplits uint32
}

// ExternalScanDescriptor is the TiDB-side representation of the format-neutral
// tipb ExternalScan message. It is converted to protobuf by the protocol layer.
type ExternalScanDescriptor struct {
	ProtocolVersion      uint32
	QueryID              string
	FragmentID           string
	Binding              ExternalSnapshotBinding
	ProjectedColumns     []ExternalProjectedColumn
	Predicate            []byte
	Splits               []ExternalScanSplit
	DeleteFiles          []ExternalDeleteFile
	StorageProfileRef    string
	RuntimeFilterPolicy  string
	ResourceLimits       ExternalResourceLimits
	RequiredCapabilities []string
}

type ExternalProjectedColumn struct {
	ColumnID  int64
	Name      string
	FieldType []byte
}

type ExternalDeleteFile struct {
	URI           string
	DeleteKind    string
	FormatPayload []byte
}

// Validate checks the host-owned contract before dispatch. It deliberately does
// not inspect provider SDK payloads or open object storage.
func (d *ExternalScanDescriptor) Validate() error {
	if d == nil || d.ProtocolVersion == 0 {
		return ErrInvalidDescriptor
	}
	if d.ProtocolVersion != DescriptorVersion {
		return ErrUnsupportedDescriptor
	}
	if d.Binding.Format.Kind == "" {
		return ErrMissingExternalFormat
	}
	if d.StorageProfileRef == "" {
		return ErrMissingStorageProfile
	}
	if d.QueryID == "" || d.FragmentID == "" || d.Binding.TableIdentity == "" || d.Binding.VersionIdentity == "" || d.Binding.SchemaIdentity == "" {
		return ErrInvalidDescriptor
	}
	if d.Binding.ConsistencyMode != "snapshot_at_start" && d.Binding.ConsistencyMode != "cdc_watermark" && d.Binding.ConsistencyMode != "materialized_strong" {
		return ErrInvalidDescriptor
	}
	if containsCredentialMaterial(d.StorageProfileRef) {
		return ErrCredentialInDescriptor
	}
	seen := make(map[string]struct{}, len(d.Splits))
	for _, split := range d.Splits {
		if split.ID == "" || split.FileURI == "" || split.FileFormat == "" {
			return ErrInvalidDescriptor
		}
		if _, exists := seen[split.ID]; exists {
			return ErrInvalidDescriptor
		}
		seen[split.ID] = struct{}{}
		if containsCredentialMaterial(split.FileURI) {
			return ErrCredentialInDescriptor
		}
	}
	return nil
}

func containsCredentialMaterial(value string) bool {
	value = strings.ToLower(value)
	for _, marker := range []string{"password=", "secret=", "token=", "access_key=", "bearer "} {
		if strings.Contains(value, marker) {
			return true
		}
	}
	return false
}
