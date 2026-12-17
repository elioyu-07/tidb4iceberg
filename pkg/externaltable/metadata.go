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

package externaltable

import "context"

// SnapshotMetadata describes metadata inspection on a bound snapshot.
type SnapshotMetadata interface {
	SnapshotVersion() (int64, bool)
	WalkSnapshotFiles(context.Context, func(SnapshotFile) error) error
}

// SnapshotFileContent describes how a file participates in a snapshot.
type SnapshotFileContent string

const (
	SnapshotDataFile           SnapshotFileContent = "Data"
	SnapshotPositionDeleteFile SnapshotFileContent = "Positional_Deletes"
	SnapshotEqualityDeleteFile SnapshotFileContent = "Equality_Deletes"
)

// SnapshotFile contains the physical file metadata exposed by snapshot inspection.
// RecordCount is the stored record count before applying deletes.
type SnapshotFile struct {
	Version                int64
	SpecID                 int32
	Partition              string
	Content                SnapshotFileContent
	Path, Format           string
	RecordCount, SizeBytes int64
}
