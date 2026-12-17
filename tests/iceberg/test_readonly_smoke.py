# Copyright 2026 PingCAP, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.


import json
import unittest

from readonly_smoke import runtime_scan_stats


class RuntimeScanStatsTest(unittest.TestCase):
    def test_build_key_counts_round_trip(self):
        for value, expected in (("128", 128), ("4096", 4096), (">4096", ">4096"), (">8192", ">8192")):
            with self.subTest(value=value):
                scan = f"TableFullScan [iceberg] iceberg: {{data_files_opened: 1, build_keys: {value}}}"
                stats = json.loads(json.dumps(runtime_scan_stats([scan])))
                self.assertEqual(stats, {"data_files_opened": 1, "build_keys": expected})

    def test_build_key_count_remains_absent_without_runtime_filter(self):
        scan = "TableFullScan [iceberg] iceberg: {data_files_opened: 1}"
        self.assertEqual(runtime_scan_stats([scan]), {"data_files_opened": 1})
