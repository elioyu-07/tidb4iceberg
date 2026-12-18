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

import (
	"crypto/sha256"
	"encoding/base32"
	"encoding/json"
	"strings"
)

// The reserved encodings deliberately preserve existing Iceberg table grants.
// They are not SQL catalog or table names.
const (
	externalTableGrantPrefix = "\x00#:"
	externalNamespacePrefix  = "\x00#c:"
)

// ExternalDiscoveryGrantScope has no namespace digest and cannot identify an
// actual namespace. A SELECT check with this scope and no table only considers
// global privileges, never native wildcard database grants.
const ExternalDiscoveryGrantScope = externalNamespacePrefix

// ExternalNamespaceGrantDB encodes an external namespace. Providers must
// include their stable source identity, not just a display/catalog name.
func ExternalNamespaceGrantDB(identity ...string) string {
	return externalNamespacePrefix + grantDigest(identity)
}

// ExternalTableGrantKey binds a grant to a stable relation within its scope.
// A replaced table needs a new stableID even if its SQL name was reused.
func ExternalTableGrantKey(scope, stableID string) string {
	return externalTableGrantPrefix + grantDigest([]string{scope, stableID})
}

func grantDigest(identity []string) string {
	encoded, _ := json.Marshal(identity)
	digest := sha256.Sum256(encoded)
	return base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(digest[:])
}

// IsExternalGrantNamespace identifies a scope reserved for external tables.
func IsExternalGrantNamespace(db string) bool {
	return strings.HasPrefix(db, externalNamespacePrefix)
}

// IsExternalTableGrantKey identifies a key reserved for external tables.
func IsExternalTableGrantKey(key string) bool {
	return strings.HasPrefix(key, externalTableGrantPrefix)
}
