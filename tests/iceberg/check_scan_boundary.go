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

// check_scan_boundary guards the shared SQL scan path against direct SDK
// dependencies, while keeping compatibility adapters explicit.
package main

import (
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
)

func main() {
	dirs := []string{
		"pkg/externaltable", "pkg/externaltable/scanapi", "pkg/planner/core",
		"pkg/planner/core/base", "pkg/planner/core/resolve", "pkg/planner/core/joinorder",
		"pkg/planner/core/operator/logicalop", "pkg/executor", "pkg/executor/join",
		"pkg/privilege", "pkg/privilege/privileges",
	}
	boundaries := map[string]bool{
		"pkg/planner/core/preprocess.go": true, // SQL-managed Catalog binding and metadata statements
		"pkg/executor/grant.go":          true, // legacy Catalog administration
		"pkg/executor/show.go":           true, // legacy Catalog and snapshot inspection
	}
	var failures []string
	for _, dir := range dirs {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		must(err)
		for _, file := range files {
			if strings.HasSuffix(file, "_test.go") {
				continue
			}
			f, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.ImportsOnly)
			must(err)
			for _, im := range f.Imports {
				path, err := strconv.Unquote(im.Path.Value)
				must(err)
				if sdk(path) || strings.HasPrefix(path, "github.com/pingcap/tidb/pkg/icebergcatalog") && !boundaries[file] {
					failures = append(failures, file+": forbidden dependency "+path)
				}
			}
		}
		rule, err := os.ReadFile(filepath.Join(dir, "BUILD.bazel"))
		must(err)
		// Existing test dependencies are not restrictions on shared Go libraries.
		library, _, _ := strings.Cut(string(rule), "\ngo_test(")
		for _, line := range strings.Split(library, "\n") {
			if strings.Contains(line, "@com_github_apache_iceberg_go") || strings.Contains(line, "@com_github_apache_arrow_go") {
				failures = append(failures, dir+"/BUILD.bazel: forbidden SDK "+strings.TrimSpace(line))
			}
		}
	}
	out, err := exec.Command("go", "list", "-deps", "./pkg/internal/externaltabletest").CombinedOutput()
	if err != nil {
		must(fmt.Errorf("cannot inspect independent adapter: %w\n%s", err, out))
	}
	for _, path := range strings.Fields(string(out)) {
		if sdk(path) || strings.HasPrefix(path, "github.com/pingcap/tidb/pkg/icebergcatalog") {
			failures = append(failures, "memory adapter: forbidden transitive dependency "+path)
		}
	}
	for _, failure := range failures {
		fmt.Fprintln(os.Stderr, failure)
	}
	if len(failures) > 0 {
		os.Exit(1)
	}
	fmt.Println("External scan dependency boundaries passed.")
}

func sdk(path string) bool {
	return strings.HasPrefix(path, "github.com/apache/iceberg-go") ||
		strings.HasPrefix(path, "github.com/apache/arrow-go")
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
