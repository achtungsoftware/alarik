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

@testable import Alarik

@Suite("ErasureCodedObjectHandler tests", .serialized)
struct ErasureCodedObjectHandlerTests {
    private func createTempPath() -> String {
        let temp = NSTemporaryDirectory()
        let uuid = UUID().uuidString
        return "\(temp)ec-test-\(uuid)/0.ecshard"
    }

    private func cleanup(path: String) {
        let fileURL = URL(fileURLWithPath: path)
        try? FileManager.default.removeItem(at: fileURL.deletingLastPathComponent())
    }

    private func testMeta(size: Int) -> ObjectMeta {
        ObjectMeta(
            bucketName: "b", key: "k", size: size, contentType: "application/octet-stream",
            etag: "etag", updatedAt: Date(timeIntervalSince1970: 1_700_000_000))
    }

    // MARK: - Path scheme

    @Test("shardPath and versionedShardPath produce distinct, extension-correct paths")
    func pathSchemeIsWellFormed() {
        let plain = ErasureCodedObjectHandler.shardPath(bucketName: "b", key: "k", shardIndex: 2)
        #expect(plain.hasSuffix("2.ecshard"))
        #expect(plain.contains("k.ecshards/"))

        let versioned = ErasureCodedObjectHandler.versionedShardPath(
            bucketName: "b", key: "k", versionId: "v1", shardIndex: 2)
        #expect(versioned.hasSuffix("2.ecshard"))
        #expect(versioned.contains("k.versions/v1.ecshards/"))
        #expect(plain != versioned)
    }

    @Test("shardPath sanitizes path traversal in the key")
    func pathSchemeSanitizesTraversal() {
        let path = ErasureCodedObjectHandler.shardPath(
            bucketName: "b", key: "../../etc/passwd", shardIndex: 0)
        #expect(!path.contains(".."))
    }

    @Test("versionedShardBasePath sanitizes path traversal in a client-supplied versionId")
    func versionedPathSanitizesVersionIdTraversal() {
        // A client can pass an arbitrary ?versionId= on GET/DELETE; it must never escape the
        // key's .versions/ directory (this path is removeItem'd recursively on delete).
        let base = ErasureCodedObjectHandler.versionedShardBasePath(
            bucketName: "b", key: "k", versionId: "../../other-bucket/victim")
        #expect(!base.contains(".."))
        #expect(base.contains("k.versions/"))
        // The sanitized remainder stays inside the .versions directory.
        #expect(base.hasSuffix(".ecshards/"))

        // The legacy .obj path builder shares the same guarantee.
        let legacy = ObjectFileHandler.versionedPath(
            for: "b", key: "k", versionId: "../../../etc/passwd")
        #expect(!legacy.contains(".."))
        #expect(legacy.contains("k.versions/"))
        #expect(legacy.hasSuffix(".obj"))

        // Legitimate ids (32-hex, and the literal "null" sentinel) pass through untouched.
        #expect(ObjectFileHandler.sanitizedVersionId("null") == "null")
        let real = ObjectMeta.generateVersionId()
        #expect(ObjectFileHandler.sanitizedVersionId(real) == real)
    }

    @Test("a corrupt 4-byte length prefix is rejected as an invalid header, not a giant allocation")
    func corruptLengthPrefixRejected() throws {
        let path = createTempPath()
        defer { cleanup(path: path) }
        try FileManager.default.createDirectory(
            atPath: (path as NSString).deletingLastPathComponent, withIntermediateDirectories: true)

        // 0xFFFFFFFF length prefix + a little garbage - simulates bit rot in the first bytes.
        // Without the cap this attempted a ~4 GiB allocation on open (and the scrubber opens
        // every local shard, so one rotted byte could OOM the process).
        var bytes = Data([0xFF, 0xFF, 0xFF, 0xFF])
        bytes.append(Data(repeating: 0xAB, count: 64))
        try bytes.write(to: URL(fileURLWithPath: path))

        #expect(throws: ErasureCodedObjectHandlerError.self) {
            _ = try ErasureCodedShardReader(path: path)
        }
    }

    @Test("a decodable header with out-of-band field values is rejected as invalid")
    func corruptHeaderFieldsRejected() throws {
        let path = createTempPath()
        defer { cleanup(path: path) }
        try FileManager.default.createDirectory(
            atPath: (path as NSString).deletingLastPathComponent, withIntermediateDirectories: true)

        // Valid JSON, hostile values: a negative stripeUnitSize would crash readStripe's
        // allocation; a huge one would OOM it. Both must read as "this copy can't be trusted".
        let badHeader = ErasureCodedShardHeader(
            shardIndex: 0, dataShards: 2, parityShards: 2, stripeUnitSize: -64, stripeCount: 1,
            objectMeta: testMeta(size: 128))
        let json = try JSONEncoder().encode(badHeader)
        var bytes = Data()
        withUnsafeBytes(of: UInt32(json.count).bigEndian) { bytes.append(contentsOf: $0) }
        bytes.append(json)
        try bytes.write(to: URL(fileURLWithPath: path))

        #expect(throws: ErasureCodedObjectHandlerError.self) {
            _ = try ErasureCodedShardReader(path: path)
        }
    }

    @Test("the version-aware path overloads select the plain vs versioned path by nil-ness")
    func versionAwarePathOverloads() {
        // nil versionId -> the plain, non-versioned path (identical to the base overload).
        let plain = ErasureCodedObjectHandler.shardPath(
            bucketName: "b", key: "k", versionId: nil, shardIndex: 3)
        #expect(
            plain == ErasureCodedObjectHandler.shardPath(bucketName: "b", key: "k", shardIndex: 3))
        #expect(plain.contains("k.ecshards/"))

        // A concrete versionId -> the versioned path (identical to versionedShardPath).
        let versioned = ErasureCodedObjectHandler.shardPath(
            bucketName: "b", key: "k", versionId: "v9", shardIndex: 3)
        #expect(
            versioned
                == ErasureCodedObjectHandler.versionedShardPath(
                    bucketName: "b", key: "k", versionId: "v9", shardIndex: 3))
        #expect(versioned.contains("k.versions/v9.ecshards/"))

        let plainBase = ErasureCodedObjectHandler.shardBasePath(
            bucketName: "b", key: "k", versionId: nil)
        #expect(plainBase == ErasureCodedObjectHandler.shardBasePath(bucketName: "b", key: "k"))
        let versionedBase = ErasureCodedObjectHandler.shardBasePath(
            bucketName: "b", key: "k", versionId: "v9")
        #expect(
            versionedBase
                == ErasureCodedObjectHandler.versionedShardBasePath(
                    bucketName: "b", key: "k", versionId: "v9"))
    }

    // MARK: - Writer/reader round trip

    @Test("writer + reader round-trips a header and several stripes")
    func writerReaderRoundTrips() throws {
        let path = createTempPath()
        defer { cleanup(path: path) }

        let header = ErasureCodedShardHeader(
            shardIndex: 3, dataShards: 4, parityShards: 2, stripeUnitSize: 16, stripeCount: 3,
            objectMeta: testMeta(size: 48))

        var writer = try ErasureCodedShardWriter(path: path, header: header)
        let stripes = (0..<3).map { i in Data((0..<16).map { UInt8(($0 + i * 16) % 256) }) }
        for stripe in stripes {
            try writer.appendStripe(stripe)
        }
        try writer.finish()

        #expect(FileManager.default.fileExists(atPath: path))

        let reader = try ErasureCodedShardReader(path: path)
        #expect(reader.header.shardIndex == 3)
        #expect(reader.header.dataShards == 4)
        #expect(reader.header.parityShards == 2)
        #expect(reader.header.stripeCount == 3)
        #expect(reader.header.objectMeta.size == 48)

        for (i, expected) in stripes.enumerated() {
            #expect(try reader.readStripe(i) == expected)
        }
        reader.close()
    }

    @Test("reading a corrupted stripe throws checksumMismatch instead of returning bad bytes")
    func corruptedStripeThrows() throws {
        let path = createTempPath()
        defer { cleanup(path: path) }

        let header = ErasureCodedShardHeader(
            shardIndex: 0, dataShards: 2, parityShards: 1, stripeUnitSize: 8, stripeCount: 1,
            objectMeta: testMeta(size: 16))
        var writer = try ErasureCodedShardWriter(path: path, header: header)
        try writer.appendStripe(Data(repeating: 0xAB, count: 8))
        try writer.finish()

        // Flip a byte inside the stripe payload (after the 4-byte length prefix, header JSON,
        // and 32-byte checksum) without touching the checksum itself.
        var raw = try Data(contentsOf: URL(fileURLWithPath: path))
        let corruptOffset = raw.count - 1
        raw[corruptOffset] = raw[corruptOffset] ^ 0xFF
        try raw.write(to: URL(fileURLWithPath: path))

        let reader = try ErasureCodedShardReader(path: path)
        #expect(throws: ErasureCodedObjectHandlerError.self) {
            try reader.readStripe(0)
        }
        reader.close()
    }

    @Test("reading an out-of-range stripe index throws")
    func outOfRangeStripeThrows() throws {
        let path = createTempPath()
        defer { cleanup(path: path) }

        let header = ErasureCodedShardHeader(
            shardIndex: 0, dataShards: 2, parityShards: 1, stripeUnitSize: 8, stripeCount: 1,
            objectMeta: testMeta(size: 16))
        var writer = try ErasureCodedShardWriter(path: path, header: header)
        try writer.appendStripe(Data(repeating: 0, count: 8))
        try writer.finish()

        let reader = try ErasureCodedShardReader(path: path)
        #expect(throws: ErasureCodedObjectHandlerError.self) {
            try reader.readStripe(5)
        }
        reader.close()
    }

    @Test("a failed write (aborted mid-way) never leaves a visible file behind")
    func abortedWriteLeavesNoFile() throws {
        let path = createTempPath()
        defer { cleanup(path: path) }

        let header = ErasureCodedShardHeader(
            shardIndex: 0, dataShards: 2, parityShards: 1, stripeUnitSize: 8, stripeCount: 1,
            objectMeta: testMeta(size: 8))
        var writer = try ErasureCodedShardWriter(path: path, header: header)
        try writer.appendStripe(Data(repeating: 0, count: 8))
        writer.abort()

        #expect(!FileManager.default.fileExists(atPath: path))
    }

    // MARK: - Staged non-versioned writes

    private func write(_ text: String, to path: String) throws {
        try FileManager.default.createDirectory(
            atPath: (path as NSString).deletingLastPathComponent, withIntermediateDirectories: true)
        try Data(text.utf8).write(to: URL(fileURLWithPath: path))
    }

    private func read(_ path: String) -> String? {
        FileManager.default.contents(atPath: path).map { String(decoding: $0, as: UTF8.self) }
    }

    @Test("commitStagedShards replaces the previous generation and removes the stage")
    func commitStagedReplacesPreviousGeneration() throws {
        let bucket = "stage-bucket"
        defer {
            try? FileManager.default.removeItem(at: BucketHandler.bucketURL(for: bucket))
            ErasureCodedObjectHandler.cleanupStagingOrphans()
        }
        let live0 = ErasureCodedObjectHandler.shardPath(bucketName: bucket, key: "k", shardIndex: 0)
        let live1 = ErasureCodedObjectHandler.shardPath(bucketName: bucket, key: "k", shardIndex: 1)
        try write("old-0", to: live0)
        try write("old-1", to: live1)

        let token = UUID().uuidString
        try write("new-0", to: ErasureCodedObjectHandler.stagingShardPath(token: token, shardIndex: 0))
        try write("new-1", to: ErasureCodedObjectHandler.stagingShardPath(token: token, shardIndex: 1))

        // Until the commit the live object is untouched.
        #expect(read(live0) == "old-0")

        try ErasureCodedObjectHandler.commitStagedShards(token: token, bucketName: bucket, key: "k")
        #expect(read(live0) == "new-0")
        #expect(read(live1) == "new-1")
        #expect(
            !FileManager.default.fileExists(
                atPath: ErasureCodedObjectHandler.stagingBasePath(token: token)))
    }

    @Test("discardStagedShards drops only the stage; an empty stage cannot be committed")
    func discardAndEmptyStage() throws {
        let bucket = "stage-bucket"
        defer {
            try? FileManager.default.removeItem(at: BucketHandler.bucketURL(for: bucket))
            ErasureCodedObjectHandler.cleanupStagingOrphans()
        }
        let live0 = ErasureCodedObjectHandler.shardPath(bucketName: bucket, key: "k", shardIndex: 0)
        try write("old-0", to: live0)
        let token = UUID().uuidString
        try write("new-0", to: ErasureCodedObjectHandler.stagingShardPath(token: token, shardIndex: 0))

        ErasureCodedObjectHandler.discardStagedShards(token: token)
        #expect(read(live0) == "old-0")
        #expect(
            !FileManager.default.fileExists(
                atPath: ErasureCodedObjectHandler.stagingBasePath(token: token)))
        #expect(throws: (any Error).self) {
            try ErasureCodedObjectHandler.commitStagedShards(
                token: token, bucketName: bucket, key: "k")
        }
    }

    @Test("staging tokens cannot escape the staging directory")
    func stagingTokenIsSanitized() {
        let path = ErasureCodedObjectHandler.stagingShardPath(token: "../../etc/x", shardIndex: 0)
        #expect(path.hasPrefix(ErasureCodedObjectHandler.stagingDirectory))
        #expect(!path.contains(".."))
        #expect(!path.contains("/etc/"))
    }

    @Test("cleanupStagingOrphans empties the staging area")
    func cleanupStaging() throws {
        try write("x", to: ErasureCodedObjectHandler.stagingShardPath(token: "abc", shardIndex: 3))
        ErasureCodedObjectHandler.cleanupStagingOrphans()
        #expect(!FileManager.default.fileExists(atPath: ErasureCodedObjectHandler.stagingDirectory))
    }

    @Test("removeStagingOrphans drops only stages older than the cutoff")
    func removeStagingOrphansByAge() throws {
        defer { ErasureCodedObjectHandler.cleanupStagingOrphans() }
        try write("old", to: ErasureCodedObjectHandler.stagingShardPath(token: "old-token", shardIndex: 0))
        try write("new", to: ErasureCodedObjectHandler.stagingShardPath(token: "new-token", shardIndex: 0))
        try FileManager.default.setAttributes(
            [.modificationDate: Date().addingTimeInterval(-7200)],
            ofItemAtPath: ErasureCodedObjectHandler.stagingBasePath(token: "old-token"))

        ErasureCodedObjectHandler.removeStagingOrphans(olderThan: 3600)

        #expect(
            !FileManager.default.fileExists(
                atPath: ErasureCodedObjectHandler.stagingBasePath(token: "old-token")))
        #expect(
            FileManager.default.fileExists(
                atPath: ErasureCodedObjectHandler.stagingBasePath(token: "new-token")))
    }

    // MARK: - Any-shard discovery

    /// A header-only shard file (zero stripes) at `path`, enough for discovery and listing.
    private func writeShard(index: Int, meta: ObjectMeta, to path: String) throws {
        try FileManager.default.createDirectory(
            atPath: (path as NSString).deletingLastPathComponent, withIntermediateDirectories: true)
        var writer = try ErasureCodedShardWriter(
            path: path,
            header: ErasureCodedShardHeader(
                shardIndex: index, dataShards: 2, parityShards: 2, stripeUnitSize: 4096,
                stripeCount: 0, objectMeta: meta))
        try writer.finish()
    }

    @Test("objects whose only local shard is not index 0 are still listed, as current and as versions")
    func listingsDiscoverAnyShardIndex() throws {
        let bucket = "anyshard-bucket"
        defer { try? FileManager.default.removeItem(at: BucketHandler.bucketURL(for: bucket)) }
        let plain = ObjectMeta(
            bucketName: bucket, key: "docs/plain.txt", size: 3, contentType: "text/plain",
            etag: "e1", updatedAt: Date(), versionId: nil, isLatest: true, isDeleteMarker: false)
        try writeShard(
            index: 2, meta: plain,
            to: ErasureCodedObjectHandler.shardPath(bucketName: bucket, key: plain.key, shardIndex: 2))
        let versioned = ObjectMeta(
            bucketName: bucket, key: "docs/versioned.txt", size: 3, contentType: "text/plain",
            etag: "e2", updatedAt: Date(), versionId: "v1", isLatest: true, isDeleteMarker: false)
        try writeShard(
            index: 3, meta: versioned,
            to: ErasureCodedObjectHandler.versionedShardPath(
                bucketName: bucket, key: versioned.key, versionId: "v1", shardIndex: 3))
        // Every versioned write leaves the pointer behind; it, not the header, makes v1 current.
        try ObjectFileHandler.updateLatestPointer(bucketName: bucket, key: versioned.key, versionId: "v1")

        let discovered = ErasureCodedObjectHandler.listLocalShardVersions(bucketName: bucket)
        #expect(Set(discovered.map(\.key)) == ["docs/plain.txt", "docs/versioned.txt"])
        #expect(
            ErasureCodedObjectHandler.listLocalShardVersions(bucketName: bucket, key: "docs/plain.txt")
                .map(\.key) == ["docs/plain.txt"])

        // Folder view (directory fast path) and recursive walk both see the plain object.
        let (folder, _, _, _) = try ObjectFileHandler.listObjects(
            bucketName: bucket, prefix: "docs/", delimiter: "/")
        #expect(Set(folder.map(\.key)) == ["docs/plain.txt", "docs/versioned.txt"])
        let (recursive, _, _, _) = try ObjectFileHandler.listObjects(
            bucketName: bucket, prefix: "docs/", delimiter: nil)
        #expect(Set(recursive.map(\.key)) == ["docs/plain.txt", "docs/versioned.txt"])

        // The versions listing sees the version held only as shard 3.
        let (versions, _, _, _, _, _) = try ObjectFileHandler.listAllVersions(
            bucketName: bucket, prefix: "", delimiter: nil, keyMarker: nil, versionIdMarker: nil,
            maxKeys: 1000)
        #expect(versions.contains { $0.key == "docs/versioned.txt" && $0.versionId == "v1" })
        #expect(
            try ObjectFileHandler.listVersions(bucketName: bucket, key: "docs/versioned.txt")
                .map(\.versionId) == ["v1"])
    }

    @Test("two local shards of one version are one listing entry")
    func duplicateIndicesCollapse() throws {
        let bucket = "anyshard-dup-bucket"
        defer { try? FileManager.default.removeItem(at: BucketHandler.bucketURL(for: bucket)) }
        let meta = ObjectMeta(
            bucketName: bucket, key: "k", size: 1, contentType: "text/plain", etag: "e",
            updatedAt: Date(), versionId: nil, isLatest: true, isDeleteMarker: false)
        for index in [1, 3] {
            try writeShard(
                index: index, meta: meta,
                to: ErasureCodedObjectHandler.shardPath(bucketName: bucket, key: "k", shardIndex: index))
        }
        #expect(ErasureCodedObjectHandler.listLocalShardVersions(bucketName: bucket).count == 1)
        let (objects, _, _, _) = try ObjectFileHandler.listObjects(bucketName: bucket)
        #expect(objects.map(\.key) == ["k"])
    }

    @Test("a stale isLatest in a shard header never outranks the .latest pointer")
    func staleShardHeaderFlagIsIgnored() throws {
        let bucket = "stale-flag-bucket"
        defer { try? FileManager.default.removeItem(at: BucketHandler.bucketURL(for: bucket)) }
        try FileManager.default.createDirectory(
            at: BucketHandler.bucketURL(for: bucket), withIntermediateDirectories: true)
        let key = "docs/k.txt"

        // An older erasure-coded version whose header still says it is latest (headers are
        // never rewritten), then a newer plain version that moved the pointer.
        let old = ObjectMeta(
            bucketName: bucket, key: key, size: 3, contentType: "text/plain", etag: "old",
            updatedAt: Date(timeIntervalSinceNow: -60), versionId: "v1", isLatest: true, isDeleteMarker: false)
        try writeShard(
            index: 3, meta: old,
            to: ErasureCodedObjectHandler.versionedShardPath(bucketName: bucket, key: key, versionId: "v1", shardIndex: 3))
        let newMeta = ObjectMeta(
            bucketName: bucket, key: key, size: 3, contentType: "text/plain", etag: "new", updatedAt: Date())
        let v2 = try ObjectFileHandler.writeVersioned(
            metadata: newMeta, data: Data("new".utf8), bucketName: bucket, key: key, versioningStatus: .enabled)

        let (objects, _, _, _) = try ObjectFileHandler.listObjects(bucketName: bucket)
        #expect(objects.map(\.versionId) == [v2])
        let chain = try ObjectFileHandler.listVersions(bucketName: bucket, key: key)
        #expect(chain.map(\.versionId) == [v2, "v1"])
        #expect(chain.map(\.isLatest) == [true, false])

        // Deleting the plain version repoints at the erasure-coded one, which the listing then
        // serves from its shard header - as current, whatever the header's flag says.
        try ObjectFileHandler.deleteVersion(
            bucketName: bucket, key: key, versionId: v2,
            removal: .delete(bypassGovernance: false))
        #expect(try ObjectFileHandler.getLatestVersionId(bucketName: bucket, key: key) == "v1")
        let (afterDelete, _, _, _) = try ObjectFileHandler.listObjects(bucketName: bucket)
        #expect(afterDelete.map(\.versionId) == ["v1"])
        #expect(afterDelete.first?.etag == "old")
    }

    @Test("commitShardFile moves the pointer only when the caller promotes the version")
    func commitShardFilePromotesOnlyOnRequest() throws {
        let bucket = "promote-bucket"
        defer { try? FileManager.default.removeItem(at: BucketHandler.bucketURL(for: bucket)) }
        let key = "k"
        let meta = ObjectMeta(
            bucketName: bucket, key: key, size: 0, contentType: "text/plain", etag: "e",
            updatedAt: Date(), versionId: "v9", isLatest: true, isDeleteMarker: false)
        let source = NSTemporaryDirectory() + "shard-\(UUID().uuidString).ecshard"
        defer { try? FileManager.default.removeItem(atPath: source) }
        try writeShard(index: 0, meta: meta, to: source)
        let final = ErasureCodedObjectHandler.versionedShardPath(
            bucketName: bucket, key: key, versionId: "v9", shardIndex: 0)

        // A rebalanced or repaired copy of an older version: header says latest, caller says no.
        try ErasureCodedObjectHandler.commitShardFile(
            sourcePath: source, finalPath: final, bucketName: bucket, key: key, promote: false)
        #expect(FileManager.default.fileExists(atPath: final))
        #expect(try ObjectFileHandler.getLatestVersionId(bucketName: bucket, key: key) == nil)

        try ErasureCodedObjectHandler.commitShardFile(
            sourcePath: source, finalPath: final, bucketName: bucket, key: key, promote: true)
        #expect(try ObjectFileHandler.getLatestVersionId(bucketName: bucket, key: key) == "v9")
    }
}
