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
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestIcebergEstimateSelectiveLargeSnapshot(t *testing.T) {
	for _, count := range []int{512, 513, 4096} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			source := largeEstimateFixture(t, count)
			estimate := source.Estimate(t.Context(), iceberg.EqualTo(iceberg.Reference("part"), int32(1)), nil)
			require.NotNil(t, estimate)
			require.True(t, estimate.FromFiles, "%+v", estimate)
			require.True(t, estimate.FilterCoversFiles)
			require.EqualValues(t, 1, estimate.Files)
			require.EqualValues(t, 1, estimate.Tasks)
			require.EqualValues(t, 10, estimate.Rows)
			require.EqualValues(t, 128, estimate.Bytes)

			summary := source.Estimate(t.Context(), nil, nil)
			require.False(t, summary.FromFiles)
			require.EqualValues(t, count, summary.Files)
			require.EqualValues(t, 10*count, summary.Rows)

			if count > maxEstimateFiles {
				dense := source.Estimate(t.Context(), iceberg.GreaterThan(iceberg.Reference("part"), int32(0)), nil)
				require.False(t, dense.FromFiles)
				require.EqualValues(t, count, dense.Files)
				require.NotEmpty(t, dense.Fallback)
			}
		})
	}
}

func TestIcebergEstimateCandidateBudget(t *testing.T) {
	part := iceberg.Reference("part")
	wide := iceberg.GreaterThan(part, int32(0))
	// Test the file budget independently of wall-clock scheduling.
	atLimit := largeEstimateFixture(t, maxEstimateFiles)
	dense, fallback := atLimit.estimateFiles(t.Context(), wide, nil, nil)
	require.Empty(t, fallback)
	require.NotNil(t, dense)
	require.EqualValues(t, maxEstimateFiles, dense.Files)

	source := writeLargeEstimateFixture(t, maxEstimateFiles+1, true)
	estimate, fallback := source.estimateFiles(t.Context(), wide, nil, nil)
	require.Nil(t, estimate)
	require.Equal(t, "candidate file budget", fallback)

	narrow, fallback := source.estimateFiles(t.Context(), iceberg.EqualTo(part, int32(1)), nil, nil)
	require.Empty(t, fallback)
	require.NotNil(t, narrow)
	require.EqualValues(t, 1, narrow.Files)

	// Locate the final entry in the dense manifest via non-partition metrics.
	// Files discarded by the metrics filter must not consume the file budget.
	filter := iceberg.NewAnd(
		iceberg.EqualTo(part, int32(2)),
		iceberg.EqualTo(iceberg.Reference("id"), int64(200_000+maxEstimateFiles-1)),
	)
	narrow, fallback = source.estimateFiles(t.Context(), filter, nil, nil)
	require.Empty(t, fallback)
	require.NotNil(t, narrow)
	require.EqualValues(t, 1, narrow.Files)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	canceled := source.Estimate(ctx, iceberg.EqualTo(part, int32(1)), nil)
	require.False(t, canceled.FromFiles)
	require.Equal(t, "planning deadline", canceled.Fallback)
}

func largeEstimateFixture(t *testing.T, count int) *ScanSource {
	t.Helper()
	return writeLargeEstimateFixture(t, count, false)
}

func writeLargeEstimateFixture(t *testing.T, count int, missingTail bool) *ScanSource {
	t.Helper()
	snapshotID, sequence := int64(1), int64(1)
	dir := t.TempDir()
	root := (&url.URL{Scheme: "file", Path: dir}).String()
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "part", Type: iceberg.Int32Type{}, Required: true},
		iceberg.NestedField{ID: 2, Name: "id", Type: iceberg.Int64Type{}, Required: true},
	)
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{1}, FieldID: 1000, Name: "part", Transform: iceberg.IdentityTransform{},
	})
	meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, root,
		iceberg.Properties{table.PropertyFormatVersion: "2"})
	require.NoError(t, err)
	schema, spec = meta.CurrentSchema(), meta.PartitionSpec()
	fieldID := spec.Field(0).FieldID
	id, found := schema.FindFieldByName("id")
	require.True(t, found)

	writeManifest := func(part int32, files int) iceberg.ManifestFile {
		entries := make([]iceberg.ManifestEntry, 0, files)
		for i := range files {
			data, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData,
				fmt.Sprintf("%s/part-%d-%d.parquet", root, part, i), iceberg.ParquetFile,
				map[int]any{fieldID: part}, nil, nil, 10, 128)
			require.NoError(t, err)
			value := int64(part)*100000 + int64(i)
			raw, err := iceberg.NewLiteral(value).MarshalBinary()
			require.NoError(t, err)
			bounds := map[int][]byte{id.ID: raw}
			data.LowerBoundValues(bounds).UpperBoundValues(bounds)
			entries = append(entries, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, data.Build()))
		}
		name := fmt.Sprintf("part-%d.avro", part)
		file, err := os.Create(filepath.Join(dir, name))
		require.NoError(t, err)
		manifest, err := iceberg.WriteManifest(root+"/"+name, file, 2, spec, schema, snapshotID, entries)
		require.NoError(t, err)
		require.NoError(t, file.Close())
		return manifest
	}
	manifests := []iceberg.ManifestFile{writeManifest(1, 1), writeManifest(2, count-1)}
	if missingTail {
		manifests = append(manifests, writeManifest(3, 1))
		require.NoError(t, os.Remove(filepath.Join(dir, "part-3.avro")))
		count++
	}
	const listName = "snap.avro"
	listFile, err := os.Create(filepath.Join(dir, listName))
	require.NoError(t, err)
	require.NoError(t, iceberg.WriteManifestList(2, listFile, snapshotID, nil, &sequence, -1, manifests))
	require.NoError(t, listFile.Close())

	builder, err := table.MetadataBuilderFromBase(meta, "")
	require.NoError(t, err)
	schemaID := schema.ID
	require.NoError(t, builder.AddSnapshot(&table.Snapshot{
		SnapshotID: snapshotID, SequenceNumber: sequence, TimestampMs: time.Now().UnixMilli(),
		ManifestList: root + "/" + listName, SchemaID: &schemaID,
		Summary: &table.Summary{Operation: table.OpAppend, Properties: iceberg.Properties{
			"total-data-files": strconv.Itoa(count), "total-records": strconv.Itoa(10 * count),
			"total-files-size": strconv.Itoa(128 * count),
		}},
	}))
	require.NoError(t, builder.SetSnapshotRef("main", snapshotID, table.BranchRef))
	meta, err = builder.Build()
	require.NoError(t, err)
	return &ScanSource{
		Table:  table.New([]string{"lake", "facts"}, meta, root+"/metadata.json", nil, nil),
		Config: config.IcebergCatalog{DataRoot: root}, snapshotID: snapshotID,
	}
}
