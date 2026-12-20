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

import Foundation
import Testing
import Vapor

@testable import Alarik

@Suite("Object Lock rules")
struct ObjectLockTests {
    private let now = Date(timeIntervalSince1970: 1_800_000_000)
    private var past: Date { now.addingTimeInterval(-3600) }
    private var soon: Date { now.addingTimeInterval(3600) }
    private var later: Date { now.addingTimeInterval(7200) }

    private func state(
        _ mode: ObjectLockMode? = nil, until: Date? = nil, legalHold: Bool? = nil,
        modifiedAt: Date? = nil
    ) -> ObjectLockState {
        ObjectLockState(
            retention: mode.map { ObjectRetention(mode: $0, retainUntil: until ?? soon) },
            legalHold: legalHold, modifiedAt: modifiedAt ?? now)
    }

    // MARK: - Deletion

    @Test("Compliance retention blocks deletion for everyone until it expires")
    func complianceBlocksDeletion() {
        let lock = state(.compliance)
        #expect(lock.blocksDeletion(at: now, bypassGovernance: false))
        #expect(lock.blocksDeletion(at: now, bypassGovernance: true))
        #expect(!lock.blocksDeletion(at: later, bypassGovernance: false))
        // The boundary itself is no longer protected: "until", not "through".
        #expect(!lock.blocksDeletion(at: soon, bypassGovernance: false))
    }

    @Test("Governance retention gives way to an explicit bypass only")
    func governanceBypass() {
        let lock = state(.governance)
        #expect(lock.blocksDeletion(at: now, bypassGovernance: false))
        #expect(!lock.blocksDeletion(at: now, bypassGovernance: true))
        #expect(!lock.blocksDeletion(at: later, bypassGovernance: false))
    }

    @Test("A legal hold blocks deletion regardless of retention, bypass or time")
    func legalHoldBlocksDeletion() {
        #expect(state(legalHold: true).blocksDeletion(at: now, bypassGovernance: true))
        #expect(state(.governance, legalHold: true).blocksDeletion(at: later, bypassGovernance: true))
        #expect(!state(legalHold: false).blocksDeletion(at: now, bypassGovernance: false))
        #expect(!state().blocksDeletion(at: now, bypassGovernance: false))
    }

    @Test("ObjectRemoval - a relocation is never refused, a delete follows the lock")
    func removalKinds() {
        let locked = state(.compliance, legalHold: true)
        #expect(!ObjectRemoval.relocation.isRefused(by: locked, at: now))
        #expect(ObjectRemoval.delete(bypassGovernance: true).isRefused(by: locked, at: now))
        #expect(!ObjectRemoval.delete(bypassGovernance: false).isRefused(by: nil, at: now))
        #expect(ObjectRemoval.delete(bypassGovernance: false).isRefused(by: state(.governance), at: now))
        #expect(!ObjectRemoval.delete(bypassGovernance: true).isRefused(by: state(.governance), at: now))
    }

    @Test("ObjectRemoval - the peer query suffix round-trips, and no parameter means an enforced delete")
    func removalQuerySuffix() {
        #expect(ObjectRemoval.relocation.internalQuerySuffix == "&relocation=true")
        #expect(ObjectRemoval.delete(bypassGovernance: true).internalQuerySuffix == "&bypassGovernance=true")
        #expect(ObjectRemoval.delete(bypassGovernance: false).internalQuerySuffix == "")
    }

    // MARK: - Retention changes

    @Test("Compliance retention can only be extended in place")
    func complianceChanges() {
        let current = ObjectRetention(mode: .compliance, retainUntil: soon)
        func permits(_ proposed: ObjectRetention?, bypass: Bool = true) -> Bool {
            ObjectLockState.permitsRetentionChange(
                from: current, to: proposed, bypassGovernance: bypass, at: now)
        }
        #expect(permits(ObjectRetention(mode: .compliance, retainUntil: later)))
        #expect(permits(ObjectRetention(mode: .compliance, retainUntil: soon)))
        #expect(!permits(ObjectRetention(mode: .compliance, retainUntil: soon.addingTimeInterval(-1))))
        #expect(!permits(ObjectRetention(mode: .governance, retainUntil: later)))
        #expect(!permits(nil))
    }

    @Test("Governance retention can be extended freely, anything else needs the bypass")
    func governanceChanges() {
        let current = ObjectRetention(mode: .governance, retainUntil: soon)
        func permits(_ proposed: ObjectRetention?, bypass: Bool) -> Bool {
            ObjectLockState.permitsRetentionChange(
                from: current, to: proposed, bypassGovernance: bypass, at: now)
        }
        let extended = ObjectRetention(mode: .governance, retainUntil: later)
        let shortened = ObjectRetention(mode: .governance, retainUntil: soon.addingTimeInterval(-60))
        let upgraded = ObjectRetention(mode: .compliance, retainUntil: later)
        #expect(permits(extended, bypass: false))
        #expect(!permits(shortened, bypass: false))
        #expect(permits(shortened, bypass: true))
        #expect(!permits(nil, bypass: false))
        #expect(permits(nil, bypass: true))
        #expect(!permits(upgraded, bypass: false))
        #expect(permits(upgraded, bypass: true))
    }

    @Test("An expired or absent retention binds nothing")
    func expiredRetentionIsFree() {
        let expired = ObjectRetention(mode: .compliance, retainUntil: past)
        #expect(
            ObjectLockState.permitsRetentionChange(
                from: expired, to: nil, bypassGovernance: false, at: now))
        #expect(
            ObjectLockState.permitsRetentionChange(
                from: nil, to: ObjectRetention(mode: .governance, retainUntil: soon),
                bypassGovernance: false, at: now))
    }

    @Test("changed - the stamp moves forward even when the clock does not")
    func changedStampsForward() {
        let original = state(.governance, modifiedAt: now)
        let sameInstant = original.changed(at: now) { $0.legalHold = true }
        #expect(sameInstant.modifiedAt > original.modifiedAt)
        #expect(sameInstant.legalHold == true)
        #expect(sameInstant.retention == original.retention)

        let clockWentBack = original.changed(at: past) { $0.retention = nil }
        #expect(clockWentBack.modifiedAt > original.modifiedAt)

        let first = ObjectLockState.unlocked.changed(at: now) { $0.legalHold = true }
        #expect(first.modifiedAt == now)
    }

    // MARK: - Replica merge

    @Test("merged - the later change wins, in either argument order")
    func mergedPrefersLater() {
        let older = state(.governance, until: later, modifiedAt: past)
        let newer = state(nil, legalHold: false, modifiedAt: now)
        #expect(ObjectLockState.merged(older, newer) == newer)
        #expect(ObjectLockState.merged(newer, older) == newer)
        #expect(ObjectLockState.merged(nil, older) == older)
        #expect(ObjectLockState.merged(older, nil) == older)
        #expect(ObjectLockState.merged(nil, nil) == nil)
    }

    @Test("merged - a newer copy cannot shorten, lift or downgrade a running compliance retention")
    func mergedKeepsComplianceFloor() {
        let floor = state(.compliance, until: later, modifiedAt: past)

        let lifted = ObjectLockState.merged(floor, state(nil, legalHold: true, modifiedAt: now))
        #expect(lifted?.retention == floor.retention)
        // Everything else about the newer copy still applies.
        #expect(lifted?.legalHold == true)
        #expect(lifted?.modifiedAt == now)

        let shortened = ObjectLockState.merged(
            state(.compliance, until: soon, modifiedAt: now), floor)
        #expect(shortened?.retention == floor.retention)

        let downgraded = ObjectLockState.merged(
            floor, state(.governance, until: later.addingTimeInterval(86_400), modifiedAt: now))
        #expect(downgraded?.retention == floor.retention)

        let extended = state(.compliance, until: later.addingTimeInterval(86_400), modifiedAt: now)
        #expect(ObjectLockState.merged(floor, extended) == extended)
    }

    @Test("merged - a compliance retention that had run out by the newer change is no floor")
    func mergedIgnoresExpiredFloor() {
        let expired = state(.compliance, until: past, modifiedAt: past.addingTimeInterval(-60))
        let cleared = state(nil, modifiedAt: now)
        #expect(ObjectLockState.merged(expired, cleared) == cleared)
    }

    // MARK: - New versions

    @Test("forNewObject - nothing without Object Lock on the bucket, or with nothing to apply")
    func newObjectWithoutLock() {
        let request = ObjectLockRequest(
            retention: ObjectRetention(mode: .governance, retainUntil: soon), legalHold: true)
        #expect(ObjectLockState.forNewObject(request: request, bucket: nil, createdAt: now) == nil)
        #expect(
            ObjectLockState.forNewObject(
                request: nil, bucket: ObjectLockConfiguration(defaultRetention: nil), createdAt: now)
                == nil)
    }

    @Test("forNewObject - the bucket default counts from creation, in days or calendar years")
    func newObjectDefaultRetention() {
        let days = ObjectLockConfiguration(
            defaultRetention: .init(mode: .governance, days: 30, years: nil))
        let fromDays = ObjectLockState.forNewObject(request: nil, bucket: days, createdAt: now)
        #expect(fromDays?.retention?.mode == .governance)
        #expect(fromDays?.retention?.retainUntil == now.addingTimeInterval(30 * 86_400))
        #expect(fromDays?.retention?.retainUntilString == "2027-02-14T08:00:00.000Z")
        #expect(fromDays?.legalHold == nil)
        #expect(fromDays?.modifiedAt == now)

        let years = ObjectLockConfiguration(
            defaultRetention: .init(mode: .compliance, days: nil, years: 1))
        let fromYears = ObjectLockState.forNewObject(request: nil, bucket: years, createdAt: now)
        let interval = fromYears!.retention!.retainUntil.timeIntervalSince(now)
        // A calendar year, so 365 or 366 days depending on the leap day in between.
        #expect(interval == 365 * 86_400 || interval == 366 * 86_400)
    }

    @Test("forNewObject - explicit settings override the default; a legal hold stands on its own")
    func newObjectExplicitSettings() {
        let bucket = ObjectLockConfiguration(
            defaultRetention: .init(mode: .governance, days: 30, years: nil))
        let explicit = ObjectRetention(mode: .compliance, retainUntil: soon)
        let overridden = ObjectLockState.forNewObject(
            request: ObjectLockRequest(retention: explicit, legalHold: nil), bucket: bucket,
            createdAt: now)
        #expect(overridden?.retention == explicit)

        let holdOnly = ObjectLockState.forNewObject(
            request: ObjectLockRequest(retention: nil, legalHold: true),
            bucket: ObjectLockConfiguration(defaultRetention: nil), createdAt: now)
        #expect(holdOnly == ObjectLockState(retention: nil, legalHold: true, modifiedAt: now))
    }

    // MARK: - Stored form

    @Test("ObjectRetention - the date survives storage to the millisecond, whatever its fraction")
    func retentionDateIsExact() throws {
        for milliseconds in [0, 1, 122, 123, 499, 500, 998, 999] {
            let text = String(format: "2027-01-15T08:00:00.%03dZ", milliseconds)
            let parsed = try #require(ObjectLockRequest.parseTimestamp(text))
            let retention = ObjectRetention(mode: .compliance, retainUntil: parsed)
            let stored = try JSONDecoder().decode(
                ObjectRetention.self, from: try JSONEncoder().encode(retention))
            #expect(stored == retention)
            #expect(stored.retainUntilString == text)
            // The same date sent again is an extension "in place", never a shortening.
            let resent = ObjectRetention(
                mode: .compliance,
                retainUntil: try #require(ObjectLockRequest.parseTimestamp(stored.retainUntilString)))
            #expect(
                ObjectLockState.permitsRetentionChange(
                    from: stored, to: resent, bypassGovernance: false,
                    at: Date(timeIntervalSince1970: 0)))
        }
    }

    @Test("ObjectMeta written before Object Lock existed decodes without a lock, and none is written back")
    func objectMetaBackwardCompatible() throws {
        let meta = ObjectMeta(
            bucketName: "b", key: "k", size: 1, contentType: "text/plain", etag: "e",
            updatedAt: now)
        let encoded = try JSONEncoder().encode(meta)
        #expect(!String(decoding: encoded, as: UTF8.self).contains("\"lock\""))
        #expect(try JSONDecoder().decode(ObjectMeta.self, from: encoded).lock == nil)

        var locked = meta
        locked.lock = state(.compliance, legalHold: true)
        let roundTripped = try JSONDecoder().decode(
            ObjectMeta.self, from: try JSONEncoder().encode(locked))
        #expect(roundTripped.lock == locked.lock)
    }

    @Test("MultipartUploadMeta written before Object Lock existed decodes without a request")
    func multipartMetaBackwardCompatible() throws {
        let legacy = """
            {"uploadId":"u","bucketName":"b","key":"k","contentType":"text/plain","metadata":{},"initiated":0}
            """
        let decoded = try JSONDecoder().decode(MultipartUploadMeta.self, from: Data(legacy.utf8))
        #expect(decoded.objectLock == nil)
    }

    @Test("ObjectLockedError - 403 for clients, 423 between nodes")
    func lockedErrorStatuses() {
        let error = ObjectLockedError(bucketName: "b", key: "k", versionId: "v1")
        #expect(error.status == .forbidden)
        #expect(error.reason.contains("v1"))
        #expect(ObjectLockedError.peerStatus == .locked)
    }
}

@Suite("Object Lock request parsing")
struct ObjectLockParsingTests {
    private let now = Date(timeIntervalSince1970: 1_800_000_000)  // 2027-01-15T08:00:00Z

    // MARK: - Timestamps

    @Test(
        "parseTimestamp - accepts the ISO 8601 forms clients send",
        arguments: [
            ("2027-01-15T08:00:00Z", 1_800_000_000.0),
            ("2027-01-15T08:00:00.000Z", 1_800_000_000.0),
            ("2027-01-15T08:00:00.5Z", 1_800_000_000.5),
            ("2027-01-15T08:00:00.25Z", 1_800_000_000.25),
            ("2027-01-15T08:00:00.123456789Z", 1_800_000_000.123456789),
            ("2027-01-15T08:00:00", 1_800_000_000.0),
            ("2027-01-15T10:00:00+02:00", 1_800_000_000.0),
            ("2027-01-15T10:00:00+0200", 1_800_000_000.0),
            ("2027-01-15T03:30:00-04:30", 1_800_000_000.0),
            ("2027-01-15t08:00:00z", 1_800_000_000.0),
            ("1970-01-01T00:00:00Z", 0.0),
            ("2024-02-29T00:00:00Z", 1_709_164_800.0),
            ("2000-03-01T00:00:00Z", 951_868_800.0),
        ])
    func parsesTimestamps(raw: String, expected: Double) throws {
        let parsed = try #require(ObjectLockRequest.parseTimestamp(raw))
        #expect(abs(parsed.timeIntervalSince1970 - expected) < 0.000_001)
    }

    @Test(
        "parseTimestamp - rejects anything that is not a full timestamp",
        arguments: [
            "", "2027-01-15", "2027-01-15T08:00", "2027-13-15T08:00:00Z", "2027-02-30T08:00:00Z",
            "2027-01-15T24:00:00Z", "2027-01-15T08:60:00Z", "2027-01-15T08:00:00.Z",
            "2027-01-15T08:00:00Zjunk", "2027-01-15T08:00:00+25:00", "2027-01-15T08:00:00+02",
            "2023-02-29T00:00:00Z", "tomorrow", "2027/01/15T08:00:00Z", "١٢٣٤-01-15T08:00:00Z",
        ])
    func rejectsTimestamps(raw: String) {
        #expect(ObjectLockRequest.parseTimestamp(raw) == nil)
    }

    @Test("parseTimestamp round-trips what the responses emit")
    func timestampRoundTrip() throws {
        let date = Date(timeIntervalSince1970: 1_800_000_000.123)
        let parsed = try #require(ObjectLockRequest.parseTimestamp(date.iso8601String))
        #expect(abs(parsed.timeIntervalSince(date)) < 0.001)
    }

    // MARK: - Headers

    private func parse(_ headers: [(String, String)]) throws -> ObjectLockRequest? {
        try ObjectLockRequest.parse(headers: HTTPHeaders(headers), now: now, requestId: "test")
    }

    private func expectError(
        _ status: HTTPResponseStatus, _ code: String, _ body: () throws -> Void,
        sourceLocation: SourceLocation = #_sourceLocation
    ) {
        do {
            try body()
            Issue.record("Expected \(code), nothing was thrown", sourceLocation: sourceLocation)
        } catch let error as S3Error {
            #expect(error.status == status, sourceLocation: sourceLocation)
            #expect(error.code == code, sourceLocation: sourceLocation)
        } catch {
            Issue.record("Expected S3Error \(code), got \(error)", sourceLocation: sourceLocation)
        }
    }

    @Test("Headers - no Object Lock header means no request")
    func noHeaders() throws {
        #expect(try parse([("content-type", "text/plain"), ("x-amz-meta-a", "b")]) == nil)
    }

    @Test("Headers - mode, date and legal hold are read; header names are case-insensitive")
    func fullHeaders() throws {
        let request = try #require(
            try parse([
                ("X-Amz-Object-Lock-Mode", "COMPLIANCE"),
                ("x-amz-object-lock-retain-until-date", "2027-02-15T08:00:00Z"),
                ("x-amz-object-lock-legal-hold", "ON"),
            ]))
        #expect(request.retention?.mode == .compliance)
        #expect(request.retention?.retainUntil == now.addingTimeInterval(31 * 86_400))
        #expect(request.legalHold == true)

        #expect(try parse([("x-amz-object-lock-legal-hold", "OFF")])
            == ObjectLockRequest(retention: nil, legalHold: false))
    }

    @Test("Headers - mode and date must come together, be valid and lie in the future")
    func invalidHeaders() {
        expectError(.badRequest, "InvalidArgument") {
            _ = try parse([("x-amz-object-lock-mode", "GOVERNANCE")])
        }
        expectError(.badRequest, "InvalidArgument") {
            _ = try parse([("x-amz-object-lock-retain-until-date", "2027-02-15T08:00:00Z")])
        }
        expectError(.badRequest, "InvalidArgument") {
            _ = try parse([
                ("x-amz-object-lock-mode", "governance"),
                ("x-amz-object-lock-retain-until-date", "2027-02-15T08:00:00Z"),
            ])
        }
        expectError(.badRequest, "InvalidArgument") {
            _ = try parse([
                ("x-amz-object-lock-mode", "GOVERNANCE"),
                ("x-amz-object-lock-retain-until-date", "next week"),
            ])
        }
        expectError(.badRequest, "InvalidArgument") {
            _ = try parse([
                ("x-amz-object-lock-mode", "GOVERNANCE"),
                ("x-amz-object-lock-retain-until-date", "2027-01-15T07:59:59Z"),
            ])
        }
        expectError(.badRequest, "InvalidArgument") {
            _ = try parse([
                ("x-amz-object-lock-mode", "GOVERNANCE"),
                ("x-amz-object-lock-retain-until-date", "2127-02-15T08:00:00Z"),
            ])
        }
        expectError(.badRequest, "InvalidArgument") {
            _ = try parse([("x-amz-object-lock-legal-hold", "yes")])
        }
    }

    @Test("Headers - a retention of exactly the maximum is accepted")
    func maximumRetention() throws {
        let request = try parse([
            ("x-amz-object-lock-mode", "COMPLIANCE"),
            ("x-amz-object-lock-retain-until-date", "2127-01-15T08:00:00Z"),
        ])
        #expect(request?.retention != nil)
    }

    @Test("Headers - an event hold is refused, not silently dropped")
    func eventHoldHeader() {
        expectError(.notImplemented, "NotImplemented") {
            _ = try parse([("x-amz-object-lock-event-hold", "ON")])
        }
    }

    @Test("bypassesGovernance - only an explicit true")
    func bypassHeader() {
        #expect(ObjectLockRequest.bypassesGovernance(["x-amz-bypass-governance-retention": "true"]))
        #expect(ObjectLockRequest.bypassesGovernance(["X-Amz-Bypass-Governance-Retention": "True"]))
        #expect(!ObjectLockRequest.bypassesGovernance(["x-amz-bypass-governance-retention": "false"]))
        #expect(!ObjectLockRequest.bypassesGovernance([:]))
    }

    // MARK: - Request bodies

    @Test("Retention XML - parses a full body, and an empty one as 'clear'")
    func retentionXML() throws {
        let full = """
            <Retention xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
              <Mode>GOVERNANCE</Mode>
              <RetainUntilDate>2027-02-15T08:00:00.000Z</RetainUntilDate>
            </Retention>
            """
        let parsed = try ObjectRetention.parse(xml: full, now: now, requestId: "test")
        #expect(parsed == ObjectRetention(mode: .governance, retainUntil: now.addingTimeInterval(31 * 86_400)))

        #expect(try ObjectRetention.parse(xml: "<Retention/>", now: now, requestId: "test") == nil)
        #expect(
            try ObjectRetention.parse(
                xml: "<Retention xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"></Retention>",
                now: now, requestId: "test") == nil)
    }

    @Test("Retention XML - partial, unknown or past values are rejected")
    func retentionXMLInvalid() {
        expectError(.badRequest, "MalformedXML") {
            _ = try ObjectRetention.parse(xml: "", now: now, requestId: "test")
        }
        expectError(.badRequest, "MalformedXML") {
            _ = try ObjectRetention.parse(
                xml: "<Retention><Mode>GOVERNANCE</Mode></Retention>", now: now, requestId: "test")
        }
        expectError(.badRequest, "MalformedXML") {
            _ = try ObjectRetention.parse(
                xml: "<Retention><Mode>FOREVER</Mode><RetainUntilDate>2027-02-15T08:00:00Z</RetainUntilDate></Retention>",
                now: now, requestId: "test")
        }
        expectError(.badRequest, "InvalidArgument") {
            _ = try ObjectRetention.parse(
                xml: "<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>2020-02-15T08:00:00Z</RetainUntilDate></Retention>",
                now: now, requestId: "test")
        }
    }

    @Test("Retention XML - what is written parses back")
    func retentionXMLRoundTrip() throws {
        let retention = ObjectRetention(mode: .compliance, retainUntil: now.addingTimeInterval(86_400))
        #expect(try ObjectRetention.parse(xml: retention.toXML(), now: now, requestId: "test") == retention)
    }

    @Test("LegalHold XML - ON, OFF, and nothing else")
    func legalHoldXML() throws {
        #expect(try LegalHoldStatus.parse(xml: "<LegalHold><Status>ON</Status></LegalHold>", requestId: "t") == .on)
        #expect(try LegalHoldStatus.parse(xml: LegalHoldStatus.off.toXML(), requestId: "t") == .off)
        expectError(.badRequest, "MalformedXML") {
            _ = try LegalHoldStatus.parse(xml: "<LegalHold><Status>on</Status></LegalHold>", requestId: "t")
        }
        expectError(.badRequest, "MalformedXML") {
            _ = try LegalHoldStatus.parse(xml: "<LegalHold/>", requestId: "t")
        }
    }

    // MARK: - Bucket configuration

    private func configuration(_ rule: String) -> String {
        """
        <ObjectLockConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
          <ObjectLockEnabled>Enabled</ObjectLockEnabled>\(rule)
        </ObjectLockConfiguration>
        """
    }

    @Test("Configuration XML - a rule is optional; days or years set the default retention")
    func configurationXML() throws {
        #expect(
            try ObjectLockConfiguration.parse(xml: configuration(""), requestId: "t")
                == ObjectLockConfiguration(defaultRetention: nil))
        #expect(
            try ObjectLockConfiguration.parse(xml: "<ObjectLockConfiguration/>", requestId: "t")
                == ObjectLockConfiguration(defaultRetention: nil))

        let days = try ObjectLockConfiguration.parse(
            xml: configuration(
                "<Rule><DefaultRetention><Mode>GOVERNANCE</Mode><Days>30</Days></DefaultRetention></Rule>"),
            requestId: "t")
        #expect(days.defaultRetention == .init(mode: .governance, days: 30, years: nil))

        let years = try ObjectLockConfiguration.parse(
            xml: configuration(
                "<Rule><DefaultRetention><Mode>COMPLIANCE</Mode><Years>7</Years></DefaultRetention></Rule>"),
            requestId: "t")
        #expect(years.defaultRetention == .init(mode: .compliance, days: nil, years: 7))

        #expect(try ObjectLockConfiguration.parse(xml: years.toXML(), requestId: "t") == years)
        #expect(try ObjectLockConfiguration.parse(xml: days.toXML(), requestId: "t") == days)
        #expect(days.toXML().contains("<ObjectLockEnabled>Enabled</ObjectLockEnabled>"))
    }

    @Test("Configuration XML - rejects what S3 rejects")
    func configurationXMLInvalid() {
        func parse(_ xml: String) throws { _ = try ObjectLockConfiguration.parse(xml: xml, requestId: "t") }

        expectError(.badRequest, "MalformedXML") { try parse("") }
        expectError(.badRequest, "MalformedXML") {
            try parse(
                "<ObjectLockConfiguration><ObjectLockEnabled>Disabled</ObjectLockEnabled></ObjectLockConfiguration>")
        }
        expectError(.badRequest, "MalformedXML") {
            try parse(configuration("<Rule><DefaultRetention><Days>30</Days></DefaultRetention></Rule>"))
        }
        expectError(.badRequest, "MalformedXML") {
            try parse(configuration("<Rule><DefaultRetention><Mode>GOVERNANCE</Mode></DefaultRetention></Rule>"))
        }
        expectError(.badRequest, "MalformedXML") {
            try parse(
                configuration(
                    "<Rule><DefaultRetention><Mode>GOVERNANCE</Mode><Days>1</Days><Years>1</Years></DefaultRetention></Rule>"))
        }
        expectError(.badRequest, "InvalidArgument") {
            try parse(
                configuration("<Rule><DefaultRetention><Mode>GOVERNANCE</Mode><Days>0</Days></DefaultRetention></Rule>"))
        }
        expectError(.badRequest, "InvalidArgument") {
            try parse(
                configuration(
                    "<Rule><DefaultRetention><Mode>GOVERNANCE</Mode><Days>36501</Days></DefaultRetention></Rule>"))
        }
        expectError(.badRequest, "InvalidArgument") {
            try parse(
                configuration("<Rule><DefaultRetention><Mode>GOVERNANCE</Mode><Years>101</Years></DefaultRetention></Rule>"))
        }
        expectError(.notImplemented, "NotImplemented") {
            try parse(configuration("<Rule><DefaultEventHold><Status>ON</Status></DefaultEventHold></Rule>"))
        }
    }
}
