// Copyright 2015 PingCAP, Inc.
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

package privilege

import "testing"

func TestExternalGrantEncodingCompatibility(t *testing.T) {
	scope := ExternalNamespaceGrantDB("42", "Test")
	if scope != "\x00#c:MLYSX2B4QTTLO32JMBJ3TAQT4CILK67PXWNWIDGCVYYXJLZSTW4A" {
		t.Fatalf("Iceberg namespace encoding changed: %q", scope)
	}
	if key := ExternalTableGrantKey(scope, "00000000-0000-0000-0000-000000000001"); key != "\x00#:23ZJROKDVJMIM2MR54M32WOSERWTCWEA532TC4CU5FAJDU77GSEA" {
		t.Fatalf("Iceberg table grant encoding changed: %q", key)
	}
	if scope == ExternalNamespaceGrantDB("42", "test") || scope == ExternalNamespaceGrantDB("43", "Test") {
		t.Fatal("different real namespaces or sources share a grant scope")
	}
}
