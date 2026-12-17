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

package icebergcatalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/pingcap/tidb/pkg/externaltable"
)

const (
	maxInspectManifests = 10000
	maxInspectFiles     = 100000
	inspectTimeout      = 30 * time.Second
)

// SnapshotVersion reports the identity of the bound snapshot, if it exists.
func (s *ScanSource) SnapshotVersion() (int64, bool) {
	snapshot := s.Snapshot()
	if snapshot == nil {
		return 0, false
	}
	return snapshot.SnapshotID, true
}

// WalkSnapshotFiles lists live entries through the configured read-only I/O.
// It opens only manifest metadata, never the files listed by the manifests.
func (s *ScanSource) WalkSnapshotFiles(ctx context.Context, visit func(externaltable.SnapshotFile) error) error {
	metadata := s.Table.Metadata()
	if metadata.Version() < 1 || metadata.Version() > 2 {
		return fmt.Errorf("unsupported Iceberg format version %d", metadata.Version())
	}
	snapshot := s.Snapshot()
	if snapshot == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, inspectTimeout)
	defer cancel()
	fsys, closer, err := openDataRoot(ctx, s.Config)
	if err != nil {
		return err
	}
	defer func() { _ = closer.Close() }()
	manifests, err := snapshot.Manifests(fsys)
	if err != nil {
		return scanError(ctx, "inspect Iceberg manifest list for", err)
	}
	if len(manifests) > maxInspectManifests {
		return errors.New("Iceberg snapshot inspection exceeds the 10000 manifest limit")
	}
	specs := make(map[int32][]inspectionField)
	schemas := metadata.Schemas()
	currentSchema := s.Table.Schema()
	for _, spec := range metadata.PartitionSpecs() {
		fields := make([]inspectionField, 0, spec.NumFields())
		for _, f := range spec.Fields() {
			sourceType, ok := currentSchema.FindTypeByID(f.SourceID())
			if !ok {
				for _, oldSchema := range schemas {
					sourceType, ok = oldSchema.FindTypeByID(f.SourceID())
					if ok {
						break
					}
				}
			}
			if !ok {
				sourceType = iceberg.UnknownType{}
			}
			fields = append(fields, inspectionField{f.Name, f.FieldID, f.Transform, f.Transform.ResultType(sourceType)})
		}
		specs[int32(spec.ID())] = fields
	}
	count := 0
	for _, manifest := range manifests {
		if err := ctx.Err(); err != nil {
			return err
		}
		spec := manifest.PartitionSpecID()
		fields, ok := specs[spec]
		if !ok {
			return fmt.Errorf("Iceberg manifest refers to an unknown partition spec %d", spec)
		}
		for entry, err := range manifest.Entries(fsys, true) {
			if err != nil {
				return scanError(ctx, "inspect Iceberg manifest entries for", err)
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			count++
			if count > maxInspectFiles {
				return errors.New("Iceberg snapshot inspection exceeds the 100000 live file limit")
			}
			f := entry.DataFile()
			// Validate output paths too, not just opened metadata. Do not return
			// credentials, query params or references outside the selected root.
			if _, err := locationInDataRoot(fsys.root, f.FilePath()); err != nil {
				return err
			}
			partition, err := inspectionPartition(fields, f.Partition())
			if err != nil {
				return errors.New("Iceberg partition values could not be encoded")
			}
			if f.Count() < 0 || f.FileSizeBytes() < 0 {
				return errors.New("Iceberg manifest has invalid file statistics")
			}
			if err := visit(externaltable.SnapshotFile{
				Version: snapshot.SnapshotID, SpecID: spec, Partition: partition, Content: snapshotFileContent(f.ContentType()),
				Path: f.FilePath(), Format: string(f.FileFormat()), RecordCount: f.Count(), SizeBytes: f.FileSizeBytes(),
			}); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

func snapshotFileContent(content iceberg.ManifestEntryContent) externaltable.SnapshotFileContent {
	switch content {
	case iceberg.EntryContentData:
		return externaltable.SnapshotDataFile
	case iceberg.EntryContentPosDeletes:
		return externaltable.SnapshotPositionDeleteFile
	case iceberg.EntryContentEqDeletes:
		return externaltable.SnapshotEqualityDeleteFile
	default:
		return externaltable.SnapshotFileContent(content.String())
	}
}

type inspectionField struct {
	name       string
	id         int
	transform  iceberg.Transform
	resultType iceberg.Type
}

func inspectionPartition(fields []inspectionField, values map[int]any) (string, error) {
	// Encode human-readable transform outputs, but keep a null value distinct
	// from the literal string "null". Map keys are sorted by encoding/json.
	out := make(map[string]any, len(fields))
	for _, f := range fields {
		value := values[f.id]
		if value == nil {
			out[f.name] = nil
			continue
		}
		out[f.name] = f.transform.ToHumanStrType(f.resultType, value)
	}
	encoded, err := json.Marshal(out)
	return string(encoded), err
}
