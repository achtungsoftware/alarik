/*
Copyright 2025-present Julian Gerhards

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

import Testing

@testable import Alarik

@Suite("Linux CPU counters")
struct SystemCPUTicksTests {
    @Test("Only the aggregate line contributes, even with a large interrupt table")
    func aggregateOnly() throws {
        let sample = "cpu  10 2 3 40 5 6 7 8 0 0\ncpu0 1 2 3 4\nintr " + String(repeating: "0 ", count: 8192)
        let ticks = try #require(SystemMetrics.parseCPUTicks(Array(sample.utf8).prefix(512)))
        #expect(ticks.busy == 36)
        #expect(ticks.total == 81)
    }

    @Test("The original four fields are sufficient")
    func fourFields() throws {
        let ticks = try #require(SystemMetrics.parseCPUTicks(Array("cpu 1 2 3 4\n".utf8)[...]))
        #expect(ticks.busy == 6)
        #expect(ticks.total == 10)
    }

    @Test("Reject incomplete, malformed or overflowing rows", arguments: [
        "", "cpu0 1 2 3 4\n", "cpu 1 2 3 4", "cpu 1 2 3\n", "cpu 1 2 ? 3 4\n",
        "cpu 18446744073709551616 0 0 0\n", "cpu 18446744073709551615 0 0 1\n",
    ])
    func invalid(_ sample: String) {
        #expect(SystemMetrics.parseCPUTicks(Array(sample.utf8)[...]) == nil)
    }
}
