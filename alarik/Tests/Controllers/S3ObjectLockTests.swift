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

import Crypto
import Foundation
import NIOCore
import NIOHTTP1
import SotoCore
import SotoSignerV4
import Testing
import Vapor
import VaporTesting

@testable import Alarik

@Suite("S3 Object Lock tests", .serialized)
struct S3ObjectLockTests {
    private func withApp(_ test: (Application) async throws -> Void) async throws {
        let app = try await Application.make(.testing)
        do {
            try StorageHelper.cleanStorage()
            defer { try? StorageHelper.cleanStorage() }
            try await configure(app)
            let loadCacheLifecycle = LoadCacheLifecycle()
            try await loadCacheLifecycle.didBootAsync(app)
            try await test(app)
        } catch {
            try? StorageHelper.cleanStorage()
            try await app.asyncShutdown()
            throw error
        }
        try await app.asyncShutdown()
    }

    // MARK: - Request helpers

    private struct Reply {
        let status: HTTPStatus
        let headers: HTTPHeaders
        let body: String

        var versionId: String? { headers.first(name: "x-amz-version-id") }

        func has(code: String) -> Bool { body.contains("<Code>\(code)</Code>") }

        /// The body without the whitespace between elements, for matching across them.
        var compactBody: String {
            body.split(whereSeparator: \.isNewline)
                .map { $0.trimmingCharacters(in: .whitespaces) }.joined()
        }
    }

    /// One signed (or, with `anonymous`, unsigned) S3 request.
    private func send(
        _ app: Application, _ method: HTTPMethod, _ path: String, query: String? = nil,
        body: Data? = nil, headers: [String: String] = [:], anonymous: Bool = false
    ) async throws -> Reply {
        let fullPath = query.map { "\(path)?\($0)" } ?? path
        var requestHeaders = HTTPHeaders(headers.map { ($0.key, $0.value) })
        if !anonymous {
            let signer = AWSSigner(
                credentials: StaticCredential(accessKeyId: accessKey, secretAccessKey: secretKey),
                name: "s3", region: region)
            var toSign = HTTPHeaders([("host", host)])
            toSign.add(contentsOf: requestHeaders)
            requestHeaders = signer.signHeaders(
                url: URL(string: "http://\(host)\(fullPath)")!, method: method, headers: toSign,
                body: body.map { .data($0) } ?? .none)
        }

        var reply: Reply?
        let headersToSend = requestHeaders
        try await app.test(
            method, fullPath,
            beforeRequest: { req in
                req.headers.add(contentsOf: headersToSend)
                if let body { req.body = ByteBuffer(data: body) }
            },
            afterResponse: { res in
                reply = Reply(status: res.status, headers: res.headers, body: res.body.string)
            })
        return try #require(reply)
    }

    private func md5Header(_ data: Data) -> [String: String] {
        ["Content-MD5": Data(Insecure.MD5.hash(data: data)).base64EncodedString()]
    }

    private func timestamp(in seconds: TimeInterval) -> String {
        Date().addingTimeInterval(seconds).iso8601String
    }

    private func createLockBucket(_ app: Application, _ bucket: String) async throws {
        let reply = try await send(
            app, .PUT, "/\(bucket)", headers: ["x-amz-bucket-object-lock-enabled": "true"])
        #expect(reply.status == .ok)
    }

    private func setDefaultRetention(
        _ app: Application, _ bucket: String, mode: String, period: String
    ) async throws -> Reply {
        let xml = """
            <ObjectLockConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
              <ObjectLockEnabled>Enabled</ObjectLockEnabled>
              <Rule><DefaultRetention><Mode>\(mode)</Mode>\(period)</DefaultRetention></Rule>
            </ObjectLockConfiguration>
            """
        return try await send(app, .PUT, "/\(bucket)", query: "object-lock", body: Data(xml.utf8))
    }

    /// PUTs an object, with `Content-MD5` as S3 requires for a version under retention.
    @discardableResult
    private func putObject(
        _ app: Application, _ bucket: String, _ key: String, content: String = "payload",
        headers: [String: String] = [:]
    ) async throws -> Reply {
        let data = Data(content.utf8)
        return try await send(
            app, .PUT, "/\(bucket)/\(key)", body: data,
            headers: headers.merging(md5Header(data)) { current, _ in current })
    }

    private func lockHeaders(mode: String, until: String, legalHold: String? = nil) -> [String: String] {
        var headers = [
            "x-amz-object-lock-mode": mode, "x-amz-object-lock-retain-until-date": until,
        ]
        if let legalHold { headers["x-amz-object-lock-legal-hold"] = legalHold }
        return headers
    }

    private func putRetention(
        _ app: Application, _ bucket: String, _ key: String, versionId: String? = nil,
        mode: String?, until: String? = nil, bypass: Bool = false
    ) async throws -> Reply {
        let xml =
            mode.map {
                "<Retention xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Mode>\($0)</Mode><RetainUntilDate>\(until ?? "")</RetainUntilDate></Retention>"
            } ?? "<Retention xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"/>"
        return try await send(
            app, .PUT, "/\(bucket)/\(key)",
            query: versionId.map { "retention&versionId=\($0)" } ?? "retention",
            body: Data(xml.utf8),
            headers: bypass ? ["x-amz-bypass-governance-retention": "true"] : [:])
    }

    private func putLegalHold(
        _ app: Application, _ bucket: String, _ key: String, versionId: String? = nil, _ status: String
    ) async throws -> Reply {
        let xml = "<LegalHold xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Status>\(status)</Status></LegalHold>"
        return try await send(
            app, .PUT, "/\(bucket)/\(key)",
            query: versionId.map { "legal-hold&versionId=\($0)" } ?? "legal-hold",
            body: Data(xml.utf8))
    }

    private func deleteVersion(
        _ app: Application, _ bucket: String, _ key: String, _ versionId: String, bypass: Bool = false
    ) async throws -> Reply {
        try await send(
            app, .DELETE, "/\(bucket)/\(key)", query: "versionId=\(versionId)",
            headers: bypass ? ["x-amz-bypass-governance-retention": "true"] : [:])
    }

    private func expectDenied(_ reply: Reply, sourceLocation: SourceLocation = #_sourceLocation) {
        #expect(reply.status == .forbidden, sourceLocation: sourceLocation)
        #expect(reply.has(code: "AccessDenied"), sourceLocation: sourceLocation)
        #expect(reply.body.contains(ObjectLockState.deniedMessage), sourceLocation: sourceLocation)
    }

    // MARK: - Bucket configuration

    @Test("CreateBucket with x-amz-bucket-object-lock-enabled turns on Object Lock and versioning")
    func createBucketWithObjectLock() async throws {
        try await withApp { app in
            try await createLockBucket(app, "lock-create")

            let configuration = try await send(app, .GET, "/lock-create", query: "object-lock")
            #expect(configuration.status == .ok)
            #expect(configuration.body.contains("<ObjectLockEnabled>Enabled</ObjectLockEnabled>"))
            #expect(!configuration.body.contains("<Rule>"))

            let versioning = try await send(app, .GET, "/lock-create", query: "versioning")
            #expect(versioning.body.contains("<Status>Enabled</Status>"))
        }
    }

    @Test("GetObjectLockConfiguration - 404 for a bucket without Object Lock")
    func getConfigurationNotFound() async throws {
        try await withApp { app in
            #expect(try await send(app, .PUT, "/lock-plain").status == .ok)
            let reply = try await send(app, .GET, "/lock-plain", query: "object-lock")
            #expect(reply.status == .notFound)
            #expect(reply.has(code: "ObjectLockConfigurationNotFoundError"))
        }
    }

    @Test("PutObjectLockConfiguration - needs versioning, then enables the lock on an existing bucket")
    func putConfigurationOnExistingBucket() async throws {
        try await withApp { app in
            #expect(try await send(app, .PUT, "/lock-existing").status == .ok)

            let refused = try await setDefaultRetention(
                app, "lock-existing", mode: "GOVERNANCE", period: "<Days>1</Days>")
            #expect(refused.status == .conflict)
            #expect(refused.has(code: "InvalidBucketState"))

            let versioning = "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
            #expect(
                try await send(
                    app, .PUT, "/lock-existing", query: "versioning", body: Data(versioning.utf8)
                ).status == .ok)

            let accepted = try await setDefaultRetention(
                app, "lock-existing", mode: "COMPLIANCE", period: "<Years>2</Years>")
            #expect(accepted.status == .ok)

            let stored = try await send(app, .GET, "/lock-existing", query: "object-lock")
            #expect(stored.body.contains("<Mode>COMPLIANCE</Mode><Years>2</Years>"))

            // A configuration without a rule clears the default but not the lock.
            let cleared = try await send(
                app, .PUT, "/lock-existing", query: "object-lock",
                body: Data("<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>".utf8))
            #expect(cleared.status == .ok)
            let afterClear = try await send(app, .GET, "/lock-existing", query: "object-lock")
            #expect(afterClear.status == .ok)
            #expect(!afterClear.body.contains("<Rule>"))
        }
    }

    @Test("PutObjectLockConfiguration - a malformed or out-of-range rule is rejected and changes nothing")
    func putConfigurationInvalid() async throws {
        try await withApp { app in
            try await createLockBucket(app, "lock-invalid-config")

            let outOfRange = try await setDefaultRetention(
                app, "lock-invalid-config", mode: "GOVERNANCE", period: "<Days>0</Days>")
            #expect(outOfRange.status == .badRequest)
            #expect(outOfRange.has(code: "InvalidArgument"))

            let both = try await setDefaultRetention(
                app, "lock-invalid-config", mode: "GOVERNANCE", period: "<Days>1</Days><Years>1</Years>")
            #expect(both.status == .badRequest)
            #expect(both.has(code: "MalformedXML"))

            let stored = try await send(app, .GET, "/lock-invalid-config", query: "object-lock")
            #expect(!stored.body.contains("<Rule>"))
        }
    }

    @Test("PutBucketVersioning - versioning cannot be suspended while Object Lock is enabled")
    func versioningCannotBeSuspended() async throws {
        try await withApp { app in
            try await createLockBucket(app, "lock-no-suspend")

            let suspend = "<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>"
            let refused = try await send(
                app, .PUT, "/lock-no-suspend", query: "versioning", body: Data(suspend.utf8))
            #expect(refused.status == .conflict)
            #expect(refused.has(code: "InvalidBucketState"))
            #expect(await BucketVersioningCache.shared.getStatus(for: "lock-no-suspend") == .enabled)

            let enable = "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
            #expect(
                try await send(
                    app, .PUT, "/lock-no-suspend", query: "versioning", body: Data(enable.utf8)
                ).status == .ok)
        }
    }

    // MARK: - Writing locked versions

    @Test("PutObject - lock headers on a bucket without Object Lock are refused, not ignored")
    func putWithLockHeadersNeedsLockBucket() async throws {
        try await withApp { app in
            #expect(try await send(app, .PUT, "/lock-none").status == .ok)

            let reply = try await putObject(
                app, "lock-none", "k",
                headers: lockHeaders(mode: "GOVERNANCE", until: timestamp(in: 3600)))
            #expect(reply.status == .badRequest)
            #expect(reply.has(code: "InvalidRequest"))
            #expect(try await send(app, .HEAD, "/lock-none/k").status == .notFound)
        }
    }

    @Test("PutObject - retention and legal hold are stored and reported on HEAD, GET and the subresources")
    func putWithLockHeaders() async throws {
        try await withApp { app in
            try await createLockBucket(app, "lock-put")
            let until = timestamp(in: 3600)

            let put = try await putObject(
                app, "lock-put", "k",
                headers: lockHeaders(mode: "COMPLIANCE", until: until, legalHold: "ON"))
            #expect(put.status == .ok)
            #expect(put.versionId != nil)

            for method in [HTTPMethod.HEAD, .GET] {
                let reply = try await send(app, method, "/lock-put/k")
                #expect(reply.status == .ok)
                #expect(reply.headers.first(name: "x-amz-object-lock-mode") == "COMPLIANCE")
                #expect(reply.headers.first(name: "x-amz-object-lock-retain-until-date") == until)
                #expect(reply.headers.first(name: "x-amz-object-lock-legal-hold") == "ON")
            }

            let retention = try await send(app, .GET, "/lock-put/k", query: "retention")
            #expect(retention.status == .ok)
            #expect(retention.body.contains("<Mode>COMPLIANCE</Mode>"))
            #expect(retention.body.contains("<RetainUntilDate>\(until)</RetainUntilDate>"))

            let hold = try await send(app, .GET, "/lock-put/k", query: "legal-hold")
            #expect(hold.body.contains("<Status>ON</Status>"))
        }
    }

    @Test("PutObject - a version under retention needs Content-MD5 or a checksum for its body")
    func putUnderRetentionNeedsChecksum() async throws {
        try await withApp { app in
            try await createLockBucket(app, "lock-checksum")
            let lock = lockHeaders(mode: "GOVERNANCE", until: timestamp(in: 3600))
            let data = Data("payload".utf8)

            let bare = try await send(app, .PUT, "/lock-checksum/k", body: data, headers: lock)
            #expect(bare.status == .badRequest)
            #expect(bare.has(code: "InvalidRequest"))
            #expect(try await send(app, .HEAD, "/lock-checksum/k").status == .notFound)

            let wrongMD5 = try await send(
                app, .PUT, "/lock-checksum/k", body: data,
                headers: lock.merging(["Content-MD5": "AAAAAAAAAAAAAAAAAAAAAA=="]) { $1 })
            #expect(wrongMD5.status == .badRequest)

            let sha256 = Data(SHA256.hash(data: data)).base64EncodedString()
            let checksummed = try await send(
                app, .PUT, "/lock-checksum/k", body: data,
                headers: lock.merging(["x-amz-checksum-sha256": sha256]) { $1 })
            #expect(checksummed.status == .ok)

            // No retention, no requirement: a plain PUT into a lock bucket without a default.
            let plain = try await send(app, .PUT, "/lock-checksum/plain", body: data)
            #expect(plain.status == .ok)
            let head = try await send(app, .HEAD, "/lock-checksum/plain")
            #expect(head.headers.first(name: "x-amz-object-lock-mode") == nil)
            #expect(head.headers.first(name: "x-amz-object-lock-legal-hold") == nil)
        }
    }

    @Test("PutObject - the bucket's default retention applies, and explicit headers override it")
    func defaultRetentionApplies() async throws {
        try await withApp { app in
            try await createLockBucket(app, "lock-default")
            #expect(
                try await setDefaultRetention(
                    app, "lock-default", mode: "GOVERNANCE", period: "<Days>10</Days>"
                ).status == .ok)

            let before = Date()
            #expect(try await putObject(app, "lock-default", "defaulted").status == .ok)
            let head = try await send(app, .HEAD, "/lock-default/defaulted")
            #expect(head.headers.first(name: "x-amz-object-lock-mode") == "GOVERNANCE")
            let until = try #require(
                head.headers.first(name: "x-amz-object-lock-retain-until-date")
                    .flatMap(ObjectLockRequest.parseTimestamp))
            let expected = before.addingTimeInterval(10 * 86_400)
            #expect(abs(until.timeIntervalSince(expected)) < 60)
            // No hold was asked for, so none is reported.
            #expect(head.headers.first(name: "x-amz-object-lock-legal-hold") == nil)

            let explicit = timestamp(in: 7200)
            #expect(
                try await putObject(
                    app, "lock-default", "explicit",
                    headers: lockHeaders(mode: "COMPLIANCE", until: explicit)
                ).status == .ok)
            let explicitHead = try await send(app, .HEAD, "/lock-default/explicit")
            #expect(explicitHead.headers.first(name: "x-amz-object-lock-mode") == "COMPLIANCE")
            #expect(explicitHead.headers.first(name: "x-amz-object-lock-retain-until-date") == explicit)

            // The default makes every PUT one under retention, so the checksum rule applies.
            let bare = try await send(app, .PUT, "/lock-default/bare", body: Data("x".utf8))
            #expect(bare.status == .badRequest)
        }
    }

    @Test("PutObject - invalid lock headers are rejected before anything is stored")
    func invalidLockHeaders() async throws {
        try await withApp { app in
            try await createLockBucket(app, "lock-bad-headers")
            let cases: [[String: String]] = [
                ["x-amz-object-lock-mode": "GOVERNANCE"],
                lockHeaders(mode: "FOREVER", until: timestamp(in: 3600)),
                lockHeaders(mode: "GOVERNANCE", until: timestamp(in: -3600)),
                lockHeaders(mode: "GOVERNANCE", until: "soon"),
                ["x-amz-object-lock-legal-hold": "MAYBE"],
            ]
            for headers in cases {
                let reply = try await putObject(app, "lock-bad-headers", "k", headers: headers)
                #expect(reply.status == .badRequest, "\(headers)")
                #expect(reply.has(code: "InvalidArgument"), "\(headers)")
            }
            let eventHold = try await putObject(
                app, "lock-bad-headers", "k", headers: ["x-amz-object-lock-event-hold": "ON"])
            #expect(eventHold.status == .notImplemented)
            #expect(try await send(app, .HEAD, "/lock-bad-headers/k").status == .notFound)
        }
    }

    // MARK: - Deleting

    @Test("A compliance-locked version cannot be deleted by anyone; a simple DELETE only adds a marker")
    func complianceVersionCannotBeDeleted() async throws {
        try await withApp { app in
            try await createLockBucket(app, "lock-compliance")
            let put = try await putObject(
                app, "lock-compliance", "k", content: "keep me",
                headers: lockHeaders(mode: "COMPLIANCE", until: timestamp(in: 3600)))
            let versionId = try #require(put.versionId)

            expectDenied(try await deleteVersion(app, "lock-compliance", "k", versionId))
            expectDenied(try await deleteVersion(app, "lock-compliance", "k", versionId, bypass: true))

            let marker = try await send(app, .DELETE, "/lock-compliance/k")
            #expect(marker.status == .noContent)
            #expect(marker.headers.first(name: "x-amz-delete-marker") == "true")
            #expect(try await send(app, .GET, "/lock-compliance/k").status == .notFound)

            let stillThere = try await send(
                app, .GET, "/lock-compliance/k", query: "versionId=\(versionId)")
            #expect(stillThere.status == .ok)
            #expect(stillThere.body == "keep me")

            // The marker is not protected: removing it brings the version back.
            let markerId = try #require(marker.versionId)
            #expect(try await deleteVersion(app, "lock-compliance", "k", markerId).status == .noContent)
            #expect(try await send(app, .GET, "/lock-compliance/k").body == "keep me")
        }
    }

    @Test("A governance-locked version is deleted only with x-amz-bypass-governance-retention")
    func governanceVersionNeedsBypass() async throws {
        try await withApp { app in
            try await createLockBucket(app, "lock-governance")
            let put = try await putObject(
                app, "lock-governance", "k",
                headers: lockHeaders(mode: "GOVERNANCE", until: timestamp(in: 3600)))
            let versionId = try #require(put.versionId)

            expectDenied(try await deleteVersion(app, "lock-governance", "k", versionId))
            #expect(
                try await send(app, .GET, "/lock-governance/k", query: "versionId=\(versionId)").status
                    == .ok)

            #expect(
                try await deleteVersion(app, "lock-governance", "k", versionId, bypass: true).status
                    == .noContent)
            #expect(
                try await send(app, .GET, "/lock-governance/k", query: "versionId=\(versionId)").status
                    == .notFound)
        }
    }

    @Test("A version whose retention has run out deletes like any other")
    func expiredRetentionDeletes() async throws {
        try await withApp { app in
            try await createLockBucket(app, "lock-expired")
            // Written below the API, which (rightly) refuses a retention in the past.
            let data = Data("old".utf8)
            let versionId = try ObjectFileHandler.writeVersioned(
                metadata: ObjectMeta(
                    bucketName: "lock-expired", key: "k", size: data.count,
                    contentType: "text/plain", etag: Insecure.MD5.hash(data: data).hex,
                    updatedAt: Date(),
                    lock: ObjectLockState(
                        retention: ObjectRetention(
                            mode: .compliance, retainUntil: Date().addingTimeInterval(-1)),
                        legalHold: nil, modifiedAt: Date().addingTimeInterval(-86_400))),
                data: data, bucketName: "lock-expired", key: "k", versioningStatus: .enabled)

            #expect(try await deleteVersion(app, "lock-expired", "k", versionId).status == .noContent)
        }
    }

    @Test("DeleteObjects - a locked version fails on its own, the rest of the batch is deleted")
    func deleteObjectsReportsLockedVersions() async throws {
        try await withApp { app in
            try await createLockBucket(app, "lock-batch")
            let locked = try #require(
                try await putObject(
                    app, "lock-batch", "locked",
                    headers: lockHeaders(mode: "GOVERNANCE", until: timestamp(in: 3600))
                ).versionId)
            let free = try #require(try await putObject(app, "lock-batch", "free").versionId)

            let xml = """
                <Delete>
                  <Object><Key>locked</Key><VersionId>\(locked)</VersionId></Object>
                  <Object><Key>free</Key><VersionId>\(free)</VersionId></Object>
                </Delete>
                """
            let reply = try await send(app, .POST, "/lock-batch", query: "delete", body: Data(xml.utf8))
            #expect(reply.status == .ok)
            #expect(reply.compactBody.contains("<Deleted><Key>free</Key>"))
            #expect(
                reply.compactBody.contains(
                    "<Error><Key>locked</Key><VersionId>\(locked)</VersionId><Code>AccessDenied</Code>"))
            #expect(
                try await send(app, .GET, "/lock-batch/locked", query: "versionId=\(locked)").status == .ok)

            // The bypass header covers the whole batch.
            let bypassed = try await send(
                app, .POST, "/lock-batch", query: "delete",
                body: Data("<Delete><Object><Key>locked</Key><VersionId>\(locked)</VersionId></Object></Delete>".utf8),
                headers: ["x-amz-bypass-governance-retention": "true"])
            #expect(bypassed.compactBody.contains("<Deleted><Key>locked</Key>"))
            #expect(!bypassed.body.contains("<Error>"))
        }
    }

    // MARK: - Retention

    @Test("PutObjectRetention - compliance can be extended, never shortened, lifted or downgraded")
    func complianceRetentionChanges() async throws {
        try await withApp { app in
            try await createLockBucket(app, "lock-ret-compliance")
            let versionId = try #require(try await putObject(app, "lock-ret-compliance", "k").versionId)

            let initial = timestamp(in: 3600)
            #expect(
                try await putRetention(
                    app, "lock-ret-compliance", "k", mode: "COMPLIANCE", until: initial
                ).status == .ok)

            let extended = timestamp(in: 7200)
            #expect(
                try await putRetention(
                    app, "lock-ret-compliance", "k", versionId: versionId, mode: "COMPLIANCE",
                    until: extended
                ).status == .ok)

            // Re-sending the date it already has is not a shortening - backup software does
            // exactly this when it re-applies a job's retention.
            #expect(
                try await putRetention(
                    app, "lock-ret-compliance", "k", mode: "COMPLIANCE", until: extended
                ).status == .ok)

            expectDenied(
                try await putRetention(
                    app, "lock-ret-compliance", "k", mode: "COMPLIANCE", until: initial, bypass: true))
            expectDenied(
                try await putRetention(
                    app, "lock-ret-compliance", "k", mode: "GOVERNANCE", until: timestamp(in: 86_400),
                    bypass: true))
            expectDenied(try await putRetention(app, "lock-ret-compliance", "k", mode: nil, bypass: true))

            let stored = try await send(app, .GET, "/lock-ret-compliance/k", query: "retention")
            #expect(stored.body.contains("<Mode>COMPLIANCE</Mode>"))
            #expect(stored.body.contains("<RetainUntilDate>\(extended)</RetainUntilDate>"))
            expectDenied(try await deleteVersion(app, "lock-ret-compliance", "k", versionId, bypass: true))
        }
    }

    @Test("PutObjectRetention - governance is shortened or cleared only with the bypass")
    func governanceRetentionChanges() async throws {
        try await withApp { app in
            try await createLockBucket(app, "lock-ret-governance")
            let versionId = try #require(try await putObject(app, "lock-ret-governance", "k").versionId)

            #expect(
                try await putRetention(
                    app, "lock-ret-governance", "k", mode: "GOVERNANCE", until: timestamp(in: 7200)
                ).status == .ok)

            let shorter = timestamp(in: 3600)
            expectDenied(
                try await putRetention(app, "lock-ret-governance", "k", mode: "GOVERNANCE", until: shorter))
            expectDenied(try await putRetention(app, "lock-ret-governance", "k", mode: nil))

            #expect(
                try await putRetention(
                    app, "lock-ret-governance", "k", mode: "GOVERNANCE", until: shorter, bypass: true
                ).status == .ok)
            let shortened = try await send(app, .GET, "/lock-ret-governance/k", query: "retention")
            #expect(shortened.body.contains("<RetainUntilDate>\(shorter)</RetainUntilDate>"))

            // An empty <Retention/> with the bypass removes it altogether.
            #expect(
                try await putRetention(app, "lock-ret-governance", "k", mode: nil, bypass: true).status
                    == .ok)
            let cleared = try await send(app, .GET, "/lock-ret-governance/k", query: "retention")
            #expect(cleared.status == .notFound)
            #expect(cleared.has(code: "NoSuchObjectLockConfiguration"))
            #expect(
                try await send(app, .HEAD, "/lock-ret-governance/k").headers.first(
                    name: "x-amz-object-lock-mode") == nil)
            #expect(
                try await deleteVersion(app, "lock-ret-governance", "k", versionId).status == .noContent)
        }
    }

    @Test("PutObjectRetention - bad requests: no lock bucket, missing key, past date, malformed body")
    func retentionErrors() async throws {
        try await withApp { app in
            #expect(try await send(app, .PUT, "/lock-ret-plain").status == .ok)
            #expect(try await send(app, .PUT, "/lock-ret-plain/k", body: Data("x".utf8)).status == .ok)
            let noLockBucket = try await putRetention(
                app, "lock-ret-plain", "k", mode: "GOVERNANCE", until: timestamp(in: 3600))
            #expect(noLockBucket.status == .badRequest)
            #expect(noLockBucket.has(code: "InvalidRequest"))
            let getOnPlain = try await send(app, .GET, "/lock-ret-plain/k", query: "retention")
            #expect(getOnPlain.status == .badRequest)

            try await createLockBucket(app, "lock-ret-errors")
            let missing = try await putRetention(
                app, "lock-ret-errors", "nope", mode: "GOVERNANCE", until: timestamp(in: 3600))
            #expect(missing.status == .notFound)
            #expect(missing.has(code: "NoSuchKey"))
            #expect(
                try await send(app, .GET, "/lock-ret-errors/nope", query: "retention").status == .notFound)

            #expect(try await putObject(app, "lock-ret-errors", "k").status == .ok)
            let past = try await putRetention(
                app, "lock-ret-errors", "k", mode: "GOVERNANCE", until: timestamp(in: -60))
            #expect(past.status == .badRequest)
            #expect(past.has(code: "InvalidArgument"))

            let malformed = try await send(
                app, .PUT, "/lock-ret-errors/k", query: "retention",
                body: Data("<Retention><Mode>GOVERNANCE</Mode></Retention>".utf8))
            #expect(malformed.status == .badRequest)
            #expect(malformed.has(code: "MalformedXML"))

            // Nothing above stuck.
            let never = try await send(app, .GET, "/lock-ret-errors/k", query: "retention")
            #expect(never.status == .notFound)
            #expect(never.has(code: "NoSuchObjectLockConfiguration"))
            // And the object's own content is not what a ?retention PUT writes.
            #expect(try await send(app, .GET, "/lock-ret-errors/k").body == "payload")
        }
    }

    @Test("A delete marker has no retention or legal hold")
    func deleteMarkerHasNoLock() async throws {
        try await withApp { app in
            try await createLockBucket(app, "lock-marker")
            #expect(try await putObject(app, "lock-marker", "k").status == .ok)
            let markerId = try #require(try await send(app, .DELETE, "/lock-marker/k").versionId)

            let put = try await putRetention(
                app, "lock-marker", "k", versionId: markerId, mode: "GOVERNANCE",
                until: timestamp(in: 3600))
            #expect(put.status == .methodNotAllowed)
            let hold = try await putLegalHold(app, "lock-marker", "k", versionId: markerId, "ON")
            #expect(hold.status == .methodNotAllowed)
            let get = try await send(
                app, .GET, "/lock-marker/k", query: "retention&versionId=\(markerId)")
            #expect(get.status == .methodNotAllowed)

            // Without a version id the key simply reads as deleted.
            #expect(
                try await send(app, .GET, "/lock-marker/k", query: "legal-hold").status == .notFound)
        }
    }

    // MARK: - Legal hold

    @Test("PutObjectLegalHold - a hold blocks deletion until lifted, independent of any retention")
    func legalHoldLifecycle() async throws {
        try await withApp { app in
            try await createLockBucket(app, "lock-hold")
            let versionId = try #require(try await putObject(app, "lock-hold", "k").versionId)

            let never = try await send(app, .GET, "/lock-hold/k", query: "legal-hold")
            #expect(never.status == .notFound)
            #expect(never.has(code: "NoSuchObjectLockConfiguration"))

            #expect(try await putLegalHold(app, "lock-hold", "k", "ON").status == .ok)
            #expect(
                try await send(app, .GET, "/lock-hold/k", query: "legal-hold").body.contains(
                    "<Status>ON</Status>"))
            #expect(
                try await send(app, .HEAD, "/lock-hold/k").headers.first(
                    name: "x-amz-object-lock-legal-hold") == "ON")
            expectDenied(try await deleteVersion(app, "lock-hold", "k", versionId, bypass: true))

            #expect(
                try await putLegalHold(app, "lock-hold", "k", versionId: versionId, "OFF").status == .ok)
            #expect(
                try await send(app, .GET, "/lock-hold/k", query: "legal-hold").body.contains(
                    "<Status>OFF</Status>"))
            #expect(try await deleteVersion(app, "lock-hold", "k", versionId).status == .noContent)
        }
    }

    @Test("PutObjectLegalHold - changing the hold leaves the retention alone, and vice versa")
    func legalHoldAndRetentionAreIndependent() async throws {
        try await withApp { app in
            try await createLockBucket(app, "lock-both")
            let until = timestamp(in: 3600)
            let versionId = try #require(
                try await putObject(
                    app, "lock-both", "k", headers: lockHeaders(mode: "GOVERNANCE", until: until)
                ).versionId)

            #expect(try await putLegalHold(app, "lock-both", "k", "ON").status == .ok)
            let retention = try await send(app, .GET, "/lock-both/k", query: "retention")
            #expect(retention.body.contains("<RetainUntilDate>\(until)</RetainUntilDate>"))

            #expect(
                try await putRetention(app, "lock-both", "k", mode: nil, bypass: true).status == .ok)
            #expect(
                try await send(app, .GET, "/lock-both/k", query: "legal-hold").body.contains(
                    "<Status>ON</Status>"))
            // Retention is gone, the hold still holds.
            expectDenied(try await deleteVersion(app, "lock-both", "k", versionId, bypass: true))

            let bad = try await send(
                app, .PUT, "/lock-both/k", query: "legal-hold",
                body: Data("<LegalHold><Status>MAYBE</Status></LegalHold>".utf8))
            #expect(bad.status == .badRequest)
            #expect(bad.has(code: "MalformedXML"))
        }
    }

    // MARK: - Copy and multipart

    @Test("CopyObject - the copy takes the request's lock or the bucket default, never the source's")
    func copyDoesNotInheritLock() async throws {
        try await withApp { app in
            try await createLockBucket(app, "lock-copy")
            #expect(
                try await putObject(
                    app, "lock-copy", "source",
                    headers: lockHeaders(
                        mode: "COMPLIANCE", until: timestamp(in: 3600), legalHold: "ON")
                ).status == .ok)

            let plainCopy = try await send(
                app, .PUT, "/lock-copy/plain-copy", headers: ["x-amz-copy-source": "/lock-copy/source"])
            #expect(plainCopy.status == .ok)
            let plainHead = try await send(app, .HEAD, "/lock-copy/plain-copy")
            #expect(plainHead.headers.first(name: "x-amz-object-lock-mode") == nil)
            #expect(plainHead.headers.first(name: "x-amz-object-lock-legal-hold") == nil)
            let plainCopyVersion = try #require(plainCopy.versionId)
            #expect(
                try await deleteVersion(app, "lock-copy", "plain-copy", plainCopyVersion).status
                    == .noContent)

            let until = timestamp(in: 7200)
            let lockedCopy = try await send(
                app, .PUT, "/lock-copy/locked-copy",
                headers: lockHeaders(mode: "GOVERNANCE", until: until).merging(
                    ["x-amz-copy-source": "/lock-copy/source"]) { $1 })
            #expect(lockedCopy.status == .ok)
            let lockedHead = try await send(app, .HEAD, "/lock-copy/locked-copy")
            #expect(lockedHead.headers.first(name: "x-amz-object-lock-mode") == "GOVERNANCE")
            #expect(lockedHead.headers.first(name: "x-amz-object-lock-retain-until-date") == until)

            #expect(
                try await setDefaultRetention(
                    app, "lock-copy", mode: "COMPLIANCE", period: "<Days>1</Days>"
                ).status == .ok)
            let defaulted = try await send(
                app, .PUT, "/lock-copy/default-copy", headers: ["x-amz-copy-source": "/lock-copy/source"])
            #expect(defaulted.status == .ok)
            let defaultedVersion = try #require(defaulted.versionId)
            expectDenied(try await deleteVersion(app, "lock-copy", "default-copy", defaultedVersion))
        }
    }

    private func multipartUpload(
        _ app: Application, _ bucket: String, _ key: String, createHeaders: [String: String]
    ) async throws -> (create: Reply, complete: Reply?) {
        let create = try await send(
            app, .POST, "/\(bucket)/\(key)", query: "uploads", headers: createHeaders)
        guard create.status == .ok,
            let start = create.body.range(of: "<UploadId>"),
            let end = create.body.range(of: "</UploadId>")
        else { return (create, nil) }
        let uploadId = String(create.body[start.upperBound..<end.lowerBound])

        let part = try await send(
            app, .PUT, "/\(bucket)/\(key)", query: "partNumber=1&uploadId=\(uploadId)",
            body: Data("multipart payload".utf8))
        let etag = try #require(part.headers.first(name: "ETag"))
        let xml = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\(etag)</ETag></Part></CompleteMultipartUpload>"
        let complete = try await send(
            app, .POST, "/\(bucket)/\(key)", query: "uploadId=\(uploadId)", body: Data(xml.utf8))
        return (create, complete)
    }

    @Test("Multipart - lock headers given at CreateMultipartUpload lock the completed object")
    func multipartCarriesLock() async throws {
        try await withApp { app in
            try await createLockBucket(app, "lock-multipart")
            let until = timestamp(in: 3600)

            let (_, complete) = try await multipartUpload(
                app, "lock-multipart", "big",
                createHeaders: lockHeaders(mode: "COMPLIANCE", until: until, legalHold: "ON"))
            let completed = try #require(complete)
            #expect(completed.status == .ok)
            let versionId = try #require(completed.versionId)

            let head = try await send(app, .HEAD, "/lock-multipart/big")
            #expect(head.headers.first(name: "x-amz-object-lock-mode") == "COMPLIANCE")
            #expect(head.headers.first(name: "x-amz-object-lock-retain-until-date") == until)
            #expect(head.headers.first(name: "x-amz-object-lock-legal-hold") == "ON")
            expectDenied(try await deleteVersion(app, "lock-multipart", "big", versionId, bypass: true))
        }
    }

    @Test("Multipart - the bucket default applies at completion; lock headers need a lock bucket")
    func multipartDefaultRetention() async throws {
        try await withApp { app in
            try await createLockBucket(app, "lock-multipart-default")
            #expect(
                try await setDefaultRetention(
                    app, "lock-multipart-default", mode: "GOVERNANCE", period: "<Days>1</Days>"
                ).status == .ok)

            let (_, complete) = try await multipartUpload(
                app, "lock-multipart-default", "big", createHeaders: [:])
            let completed = try #require(complete)
            let versionId = try #require(completed.versionId)
            #expect(
                try await send(app, .HEAD, "/lock-multipart-default/big").headers.first(
                    name: "x-amz-object-lock-mode") == "GOVERNANCE")
            expectDenied(try await deleteVersion(app, "lock-multipart-default", "big", versionId))

            #expect(try await send(app, .PUT, "/lock-multipart-plain").status == .ok)
            let (create, _) = try await multipartUpload(
                app, "lock-multipart-plain", "big",
                createHeaders: lockHeaders(mode: "GOVERNANCE", until: timestamp(in: 3600)))
            #expect(create.status == .badRequest)
            #expect(create.has(code: "InvalidRequest"))
        }
    }

    // MARK: - Who sees the lock

    @Test("Lock headers are returned to the bucket's owner only, not to an anonymous reader")
    func lockHeadersAreOwnerOnly() async throws {
        try await withApp { app in
            try await createLockBucket(app, "lock-public")
            #expect(
                try await putObject(
                    app, "lock-public", "k",
                    headers: lockHeaders(
                        mode: "GOVERNANCE", until: timestamp(in: 3600), legalHold: "ON")
                ).status == .ok)

            let policy = """
                {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*",
                 "Action":"s3:GetObject","Resource":"arn:aws:s3:::lock-public/*"}]}
                """
            #expect(
                try await send(app, .PUT, "/lock-public", query: "policy", body: Data(policy.utf8))
                    .status == .noContent)

            let anonymous = try await send(app, .GET, "/lock-public/k", anonymous: true)
            #expect(anonymous.status == .ok)
            #expect(anonymous.body == "payload")
            #expect(!anonymous.headers.contains { $0.name.lowercased().hasPrefix("x-amz-object-lock") })

            let owner = try await send(app, .GET, "/lock-public/k")
            #expect(owner.headers.first(name: "x-amz-object-lock-mode") == "GOVERNANCE")

            // Reading the lock itself is never public.
            #expect(
                try await send(app, .GET, "/lock-public/k", query: "retention", anonymous: true).status
                    == .forbidden)
            #expect(
                try await send(app, .GET, "/lock-public/k", query: "legal-hold", anonymous: true).status
                    == .forbidden)
        }
    }

    // MARK: - Beyond the S3 API

    @Test("Lifecycle - expiration never removes a locked version, and still removes unlocked ones")
    func lifecycleSkipsLockedVersions() async throws {
        try await withApp { app in
            let bucketName = "lock-lifecycle"
            try await createLockBucket(app, bucketName)
            let bucket = try #require(try await Bucket.find(app: app, name: bucketName))
            bucket.lifecycleRules = [
                LifecycleRule(
                    id: "expire-noncurrent", enabled: true, prefix: "",
                    noncurrentVersionExpirationDays: 1)
            ]
            try await bucket.save(app: app)

            func write(_ key: String, daysOld: Int, lock: ObjectLockState?) throws -> String {
                let data = Data("v".utf8)
                return try ObjectFileHandler.writeVersioned(
                    metadata: ObjectMeta(
                        bucketName: bucketName, key: key, size: data.count,
                        contentType: "text/plain", etag: Insecure.MD5.hash(data: data).hex,
                        updatedAt: Date().addingTimeInterval(-Double(daysOld) * 86_400), lock: lock),
                    data: data, bucketName: bucketName, key: key, versioningStatus: .enabled)
            }
            let held = ObjectLockState(retention: nil, legalHold: true, modifiedAt: Date())
            let retained = ObjectLockState(
                retention: ObjectRetention(
                    mode: .governance, retainUntil: Date().addingTimeInterval(86_400)),
                legalHold: nil, modifiedAt: Date())

            let heldVersion = try write("held", daysOld: 30, lock: held)
            _ = try write("held", daysOld: 10, lock: nil)
            let retainedVersion = try write("retained", daysOld: 30, lock: retained)
            _ = try write("retained", daysOld: 10, lock: nil)
            let freeVersion = try write("free", daysOld: 30, lock: nil)
            _ = try write("free", daysOld: 10, lock: nil)

            try await LifecycleService.runSweep(app: app)

            func versions(_ key: String) throws -> [String?] {
                try ObjectFileHandler.listVersions(bucketName: bucketName, key: key).map(\.versionId)
            }
            #expect(try versions("held").contains(heldVersion))
            #expect(try versions("retained").contains(retainedVersion))
            #expect(try !versions("free").contains(freeVersion))
            #expect(try versions("free").count == 1)
        }
    }

    @Test("Console - Object Lock at bucket creation, no suspending, default retention on upload, locked versions kept")
    func consoleRespectsObjectLock() async throws {
        try await withApp { app in
            let token = try await loginDefaultAdminUser(app)
            let bucketName = "lock-console"

            try await app.test(
                .POST, "/api/v1/buckets",
                beforeRequest: { req in
                    req.headers.bearerAuthorization = BearerAuthorization(token: token)
                    try req.content.encode(
                        Bucket.Create(name: bucketName, versioningEnabled: false, objectLockEnabled: true))
                },
                afterResponse: { res async throws in
                    #expect(res.status == .ok)
                    let created = try res.content.decode(Bucket.ResponseDTO.self)
                    #expect(created.objectLockEnabled == true)
                    #expect(created.versioningStatus == VersioningStatus.enabled.rawValue)
                })

            try await app.test(
                .PUT, "/api/v1/buckets/\(bucketName)/versioning",
                beforeRequest: { req in
                    req.headers.bearerAuthorization = BearerAuthorization(token: token)
                    try req.content.encode(
                        InternalBucketController.VersioningStatusDTO(
                            status: VersioningStatus.suspended.rawValue))
                },
                afterResponse: { res in
                    #expect(res.status == .conflict)
                })

            #expect(
                try await setDefaultRetention(
                    app, bucketName, mode: "COMPLIANCE", period: "<Days>1</Days>"
                ).status == .ok)

            var uploadedVersionId: String?
            try await app.test(
                .POST, "/api/v1/objects?bucket=\(bucketName)&prefix=",
                beforeRequest: { req in
                    req.headers.bearerAuthorization = BearerAuthorization(token: token)
                    let boundary = "----WebKitFormBoundary\(UUID().uuidString)"
                    req.headers.replaceOrAdd(
                        name: .contentType, value: "multipart/form-data; boundary=\(boundary)")
                    var body = "--\(boundary)\r\n"
                    body += "Content-Disposition: form-data; name=\"data\"; filename=\"upload.txt\"\r\n"
                    body += "Content-Type: text/plain\r\n\r\n"
                    body += "console upload\r\n"
                    body += "--\(boundary)--\r\n"
                    req.body = ByteBuffer(string: body)
                },
                afterResponse: { res async throws in
                    #expect(res.status == .ok)
                    uploadedVersionId = try res.content.decode(ObjectMeta.ResponseDTO.self).versionId
                })
            let versionId = try #require(uploadedVersionId)

            let head = try await send(app, .HEAD, "/\(bucketName)/upload.txt")
            #expect(head.headers.first(name: "x-amz-object-lock-mode") == "COMPLIANCE")

            try await app.test(
                .DELETE, "/api/v1/objects/version?bucket=\(bucketName)&key=upload.txt&versionId=\(versionId)",
                beforeRequest: { req in
                    req.headers.bearerAuthorization = BearerAuthorization(token: token)
                },
                afterResponse: { res in
                    #expect(res.status == .forbidden)
                    #expect(res.body.string.contains("Object Lock"))
                })
            #expect(
                try await send(app, .GET, "/\(bucketName)/upload.txt", query: "versionId=\(versionId)")
                    .status == .ok)
        }
    }

    @Test("Console - deleting a bucket that holds a locked version is refused before anything is removed")
    func bucketDeleteRefusedUpFront() async throws {
        try await withApp { app in
            let token = try await loginDefaultAdminUser(app)
            let bucketName = "lock-bucket-delete"
            try await createLockBucket(app, bucketName)

            // Listed before the held key, so a delete that only stopped on reaching the lock
            // would already have removed it.
            try await putObject(app, bucketName, "a-unlocked.txt")
            let held = try await putObject(
                app, bucketName, "z-held.txt", headers: ["x-amz-object-lock-legal-hold": "ON"])
            let heldVersionId = try #require(held.headers.first(name: "x-amz-version-id"))

            func deleteBucket() async throws -> HTTPStatus {
                var status: HTTPStatus?
                try await app.test(
                    .DELETE, "/api/v1/buckets/\(bucketName)",
                    beforeRequest: { req in
                        req.headers.bearerAuthorization = BearerAuthorization(token: token)
                    },
                    afterResponse: { res in status = res.status })
                return try #require(status)
            }

            #expect(try await deleteBucket() == .forbidden)
            #expect(try await send(app, .GET, "/\(bucketName)/a-unlocked.txt").status == .ok)
            #expect(try await send(app, .GET, "/\(bucketName)/z-held.txt").status == .ok)

            #expect(
                try await putLegalHold(app, bucketName, "z-held.txt", versionId: heldVersionId, "OFF")
                    .status == .ok)
            #expect(try await deleteBucket() == .noContent)
            #expect(try await send(app, .HEAD, "/\(bucketName)").status == .notFound)
        }
    }

    @Test("Cache - a bucketObjectLock broadcast loads the configuration and keeps versioning in step")
    func cacheInvalidationLoadsConfiguration() async throws {
        try await withApp { app in
            let bucketName = "lock-cache"
            try await createLockBucket(app, bucketName)
            #expect(
                try await setDefaultRetention(
                    app, bucketName, mode: "GOVERNANCE", period: "<Days>3</Days>"
                ).status == .ok)

            // A node that missed everything since the bucket was created.
            await BucketObjectLockCache.shared.setConfiguration(for: bucketName, configuration: nil)
            await BucketVersioningCache.shared.setStatus(for: bucketName, status: .disabled)

            try await CacheReloadDispatch.apply(
                message: CacheInvalidationMessage(cache: "bucketObjectLock", op: .upsert, key: bucketName),
                app: app)
            let reloaded = await BucketObjectLockCache.shared.resolvedConfiguration(
                app: app, bucket: bucketName)
            #expect(reloaded?.defaultRetention == .init(mode: .governance, days: 3, years: nil))
            #expect(await BucketVersioningCache.shared.getStatus(for: bucketName) == .enabled)

            // An evicted entry reads through to the store instead of answering "no lock".
            try await CacheReloadDispatch.apply(
                message: CacheInvalidationMessage(cache: "bucketObjectLock", op: .remove, key: bucketName),
                app: app)
            #expect(await BucketObjectLockCache.shared.getMap()[bucketName] == nil)
            let readThrough = await BucketObjectLockCache.shared.resolvedConfiguration(
                app: app, bucket: bucketName)
            #expect(readThrough?.defaultRetention?.days == 3)
        }
    }
}
