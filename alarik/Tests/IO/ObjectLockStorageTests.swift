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

/// Object Lock is enforced where bytes are removed, not in the handlers above: these drive the
/// storage layer directly, the way a peer's replicated delete, the outbox or lifecycle does.
@Suite("Object Lock storage enforcement", .serialized)
struct ObjectLockStorageTests {
    private let enforced = ObjectRemoval.delete(bypassGovernance: false)
    private let bypassing = ObjectRemoval.delete(bypassGovernance: true)

    private func withBucket(_ name: String, _ body: (String) throws -> Void) throws {
        let root = "\(BucketHandler.rootPath)\(name)"
        try? FileManager.default.removeItem(atPath: root)
        try FileManager.default.createDirectory(atPath: root, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(atPath: root) }
        try body(name)
    }

    private func lock(
        _ mode: ObjectLockMode? = nil, until: Date = Date().addingTimeInterval(3600),
        legalHold: Bool? = nil
    ) -> ObjectLockState {
        ObjectLockState(
            retention: mode.map { ObjectRetention(mode: $0, retainUntil: until) },
            legalHold: legalHold, modifiedAt: Date())
    }

    private func meta(_ bucket: String, _ key: String, lock: ObjectLockState?) -> ObjectMeta {
        ObjectMeta(
            bucketName: bucket, key: key, size: 4, contentType: "text/plain", etag: "etag",
            updatedAt: Date(), lock: lock)
    }

    @discardableResult
    private func writeVersion(_ bucket: String, _ key: String, lock: ObjectLockState?) throws -> String {
        try ObjectFileHandler.writeVersioned(
            metadata: meta(bucket, key, lock: lock), data: Data("data".utf8), bucketName: bucket,
            key: key, versioningStatus: .enabled)
    }

    private func versionExists(_ bucket: String, _ key: String, _ versionId: String) -> Bool {
        FileManager.default.fileExists(
            atPath: ObjectFileHandler.versionedPath(for: bucket, key: key, versionId: versionId))
    }

    // MARK: - Plain versions

    @Test("deleteVersion - a compliance retention refuses every delete and keeps the bytes")
    func complianceVersionIsKept() throws {
        try withBucket("lock-store-compliance") { bucket in
            let versionId = try writeVersion(bucket, "k", lock: lock(.compliance))

            for removal in [enforced, bypassing] {
                #expect(throws: ObjectLockedError.self) {
                    try ObjectFileHandler.deleteVersion(
                        bucketName: bucket, key: "k", versionId: versionId, removal: removal)
                }
            }
            #expect(versionExists(bucket, "k", versionId))
            // Still the current version: a refused delete must not have moved the pointer.
            #expect(try ObjectFileHandler.getLatestVersionId(bucketName: bucket, key: "k") == versionId)
        }
    }

    @Test("deleteVersion - a governance retention needs the bypass")
    func governanceVersionNeedsBypass() throws {
        try withBucket("lock-store-governance") { bucket in
            let versionId = try writeVersion(bucket, "k", lock: lock(.governance))

            #expect(throws: ObjectLockedError.self) {
                try ObjectFileHandler.deleteVersion(
                    bucketName: bucket, key: "k", versionId: versionId, removal: enforced)
            }
            #expect(versionExists(bucket, "k", versionId))

            try ObjectFileHandler.deleteVersion(
                bucketName: bucket, key: "k", versionId: versionId, removal: bypassing)
            #expect(!versionExists(bucket, "k", versionId))
        }
    }

    @Test("deleteVersion - a legal hold holds even with the bypass and after the retention ran out")
    func legalHoldVersionIsKept() throws {
        try withBucket("lock-store-hold") { bucket in
            let versionId = try writeVersion(
                bucket, "k",
                lock: lock(.governance, until: Date().addingTimeInterval(-60), legalHold: true))

            #expect(throws: ObjectLockedError.self) {
                try ObjectFileHandler.deleteVersion(
                    bucketName: bucket, key: "k", versionId: versionId, removal: bypassing)
            }
            #expect(versionExists(bucket, "k", versionId))
        }
    }

    @Test("deleteVersion - an expired retention, a lifted hold and an unlocked version all delete")
    func unprotectedVersionsDelete() throws {
        try withBucket("lock-store-free") { bucket in
            let locks: [ObjectLockState?] = [
                lock(.compliance, until: Date().addingTimeInterval(-1)),
                lock(legalHold: false),
                nil,
            ]
            for (index, state) in locks.enumerated() {
                let versionId = try writeVersion(bucket, "k\(index)", lock: state)
                try ObjectFileHandler.deleteVersion(
                    bucketName: bucket, key: "k\(index)", versionId: versionId, removal: enforced)
                #expect(!versionExists(bucket, "k\(index)", versionId))
            }
        }
    }

    @Test("deleteVersion - a relocation removes this node's copy of a locked version")
    func relocationIsNeverRefused() throws {
        try withBucket("lock-store-relocation") { bucket in
            let versionId = try writeVersion(bucket, "k", lock: lock(.compliance, legalHold: true))
            try ObjectFileHandler.deleteVersion(
                bucketName: bucket, key: "k", versionId: versionId, removal: .relocation)
            #expect(!versionExists(bucket, "k", versionId))
        }
    }

    @Test("S3Service.deleteObject - reports the refusal instead of swallowing it like a missing version")
    func deleteObjectSurfacesRefusal() throws {
        try withBucket("lock-store-service") { bucket in
            let versionId = try writeVersion(bucket, "k", lock: lock(.compliance))

            #expect(throws: ObjectLockedError.self) {
                _ = try S3Service.deleteObject(
                    bucketName: bucket, key: "k", versionId: versionId, versioningStatus: .enabled,
                    removal: enforced)
            }
            #expect(versionExists(bucket, "k", versionId))

            // A version that does not exist is still success, as on S3.
            let outcome = try S3Service.deleteObject(
                bucketName: bucket, key: "k", versionId: "does-not-exist",
                versioningStatus: .enabled, removal: enforced)
            #expect(outcome.versionId == "does-not-exist")
        }
    }

    @Test("S3Service.deleteObject - a delete marker is placed over a locked version, which stays")
    func deleteMarkerOverLockedVersion() throws {
        try withBucket("lock-store-marker") { bucket in
            let versionId = try writeVersion(bucket, "k", lock: lock(.compliance, legalHold: true))

            let outcome = try S3Service.deleteObject(
                bucketName: bucket, key: "k", versionId: nil, versioningStatus: .enabled,
                removal: enforced)
            #expect(outcome.isDeleteMarker)
            #expect(versionExists(bucket, "k", versionId))

            // The marker itself carries no lock and can be removed again.
            let markerId = try #require(outcome.versionId)
            try ObjectFileHandler.deleteVersion(
                bucketName: bucket, key: "k", versionId: markerId, removal: enforced)
            #expect(try ObjectFileHandler.getLatestVersionId(bucketName: bucket, key: "k") == versionId)
        }
    }

    // MARK: - The "null" version

    @Test("A locked object at the plain path survives every way of deleting the null version")
    func lockedPlainObjectIsKept() throws {
        try withBucket("lock-store-null") { bucket in
            let path = ObjectFileHandler.storagePath(for: bucket, key: "k")
            try ObjectFileHandler.write(
                metadata: meta(bucket, "k", lock: lock(.compliance)), data: Data("data".utf8), to: path)

            // A node that still believes the bucket is unversioned.
            #expect(throws: ObjectLockedError.self) {
                _ = try S3Service.deleteObject(
                    bucketName: bucket, key: "k", versionId: nil, versioningStatus: .disabled,
                    removal: enforced)
            }
            // One that believes it is suspended: the null marker would replace the bytes.
            #expect(throws: ObjectLockedError.self) {
                _ = try S3Service.deleteObject(
                    bucketName: bucket, key: "k", versionId: nil, versioningStatus: .suspended,
                    removal: enforced)
            }
            // The null version addressed by id.
            #expect(throws: ObjectLockedError.self) {
                try ObjectFileHandler.deleteVersion(
                    bucketName: bucket, key: "k", versionId: "null", removal: enforced)
            }
            #expect(FileManager.default.fileExists(atPath: path))
        }
    }

    @Test("createNullVersionDeleteMarker - refuses to overwrite a locked null version")
    func nullMarkerKeepsLockedNullVersion() throws {
        try withBucket("lock-store-null-marker") { bucket in
            _ = try ObjectFileHandler.writeVersioned(
                metadata: meta(bucket, "k", lock: lock(legalHold: true)), data: Data("data".utf8),
                bucketName: bucket, key: "k", versioningStatus: .suspended)

            #expect(throws: ObjectLockedError.self) {
                _ = try ObjectFileHandler.createNullVersionDeleteMarker(
                    bucketName: bucket, key: "k", removal: enforced)
            }
            let (kept, _) = try ObjectFileHandler.readVersion(
                bucketName: bucket, key: "k", versionId: "null", loadData: false)
            #expect(!kept.isDeleteMarker)
            #expect(kept.lock?.legalHold == true)
        }
    }

    // MARK: - Metadata rewrites

    @Test("rewriteMetadata - a throwing transform leaves the file as it was")
    func refusedRewriteChangesNothing() throws {
        struct Refused: Error {}
        try withBucket("lock-store-rewrite") { bucket in
            let original = lock(.compliance)
            let versionId = try writeVersion(bucket, "k", lock: original)
            let path = ObjectFileHandler.versionedPath(for: bucket, key: "k", versionId: versionId)

            #expect(throws: Refused.self) {
                _ = try ObjectFileHandler.rewriteMetadata(bucketName: bucket, key: "k", at: path) {
                    $0.lock = nil
                    throw Refused()
                }
            }
            let (meta, data) = try ObjectFileHandler.read(from: path, loadData: true)
            #expect(meta.lock == original)
            #expect(data == Data("data".utf8))
        }
    }

    @Test("rewriteMetadata - the lock is stored and the payload untouched")
    func rewriteStoresLock() throws {
        try withBucket("lock-store-rewrite-ok") { bucket in
            let versionId = try writeVersion(bucket, "k", lock: nil)
            let path = ObjectFileHandler.versionedPath(for: bucket, key: "k", versionId: versionId)
            let placed = lock(.governance, legalHold: true)

            _ = try ObjectFileHandler.rewriteMetadata(bucketName: bucket, key: "k", at: path) {
                $0.lock = placed
            }
            let (meta, data) = try ObjectFileHandler.read(from: path, loadData: true)
            #expect(meta.lock == placed)
            #expect(data == Data("data".utf8))
            #expect(throws: ObjectLockedError.self) {
                try ObjectFileHandler.deleteVersion(
                    bucketName: bucket, key: "k", versionId: versionId, removal: bypassing)
            }
        }
    }

    /// The reason the check lives inside the key lock: a delete that read "unlocked" just
    /// before a retention was written must not go on to remove a version the client was then
    /// told is protected. Whichever of the two gets the lock first decides; they never both win.
    @Test("A racing delete and lock placement never both succeed")
    func deleteAndLockPlacementAreAtomic() async throws {
        let bucket = "lock-store-race"
        let root = "\(BucketHandler.rootPath)\(bucket)"
        try? FileManager.default.removeItem(atPath: root)
        try FileManager.default.createDirectory(atPath: root, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(atPath: root) }

        let placed = lock(.compliance)
        let removal = enforced
        for round in 0..<200 {
            let key = "k\(round)"
            let versionId = try writeVersion(bucket, key, lock: nil)
            let path = ObjectFileHandler.versionedPath(for: bucket, key: key, versionId: versionId)

            async let locked: Bool = Task.detached {
                (try? ObjectFileHandler.rewriteMetadata(bucketName: bucket, key: key, at: path) {
                    $0.lock = placed
                }) != nil
            }.value
            async let deleted: Bool = Task.detached {
                (try? ObjectFileHandler.deleteVersion(
                    bucketName: bucket, key: key, versionId: versionId, removal: removal)) != nil
            }.value

            let (didLock, didDelete) = await (locked, deleted)
            #expect(didLock != didDelete, "round \(round): locked=\(didLock) deleted=\(didDelete)")
            #expect(FileManager.default.fileExists(atPath: path) == didLock)
        }
    }

    // MARK: - Erasure-coded shards

    private func writeShard(_ bucket: String, _ key: String, versionId: String, lock: ObjectLockState?)
        throws -> String
    {
        let path = ErasureCodedObjectHandler.shardPath(
            bucketName: bucket, key: key, versionId: versionId, shardIndex: 1)
        try FileManager.default.createDirectory(
            atPath: (path as NSString).deletingLastPathComponent, withIntermediateDirectories: true)
        var objectMeta = meta(bucket, key, lock: lock)
        objectMeta.versionId = versionId
        var writer = try ErasureCodedShardWriter(
            path: path,
            header: ErasureCodedShardHeader(
                shardIndex: 1, dataShards: 2, parityShards: 2, stripeUnitSize: 4096,
                stripeCount: 0, objectMeta: objectMeta))
        try writer.finish()
        return path
    }

    @Test("removeShardDirectory - a shard holder refuses to drop a locked version's shard")
    func lockedShardIsKept() throws {
        try withBucket("lock-store-shard") { bucket in
            let path = try writeShard(bucket, "k", versionId: "v1", lock: lock(.governance))

            #expect(throws: ObjectLockedError.self) {
                _ = try ErasureCodedObjectHandler.removeShardDirectory(
                    bucketName: bucket, key: "k", versionId: "v1", unlessETagDiffersFrom: nil,
                    removal: enforced)
            }
            #expect(FileManager.default.fileExists(atPath: path))

            // A rebalance reclaim moves the shard elsewhere and is not a delete.
            #expect(
                try ErasureCodedObjectHandler.removeShardDirectory(
                    bucketName: bucket, key: "k", versionId: "v1", unlessETagDiffersFrom: nil,
                    removal: .relocation))
            #expect(!FileManager.default.fileExists(atPath: path))
        }
    }

    @Test("removeShardDirectory - the governance bypass and an unlocked shard both remove it")
    func unprotectedShardsAreRemoved() throws {
        try withBucket("lock-store-shard-free") { bucket in
            let governed = try writeShard(bucket, "a", versionId: "v1", lock: lock(.governance))
            #expect(
                try ErasureCodedObjectHandler.removeShardDirectory(
                    bucketName: bucket, key: "a", versionId: "v1", unlessETagDiffersFrom: nil,
                    removal: bypassing))
            #expect(!FileManager.default.fileExists(atPath: governed))

            let unlocked = try writeShard(bucket, "b", versionId: "v1", lock: nil)
            #expect(
                try ErasureCodedObjectHandler.removeShardDirectory(
                    bucketName: bucket, key: "b", versionId: "v1", unlessETagDiffersFrom: nil,
                    removal: enforced))
            #expect(!FileManager.default.fileExists(atPath: unlocked))
        }
    }

    @Test("rewriteShardMetadata - a throwing transform leaves the shard header as it was")
    func refusedShardRewriteChangesNothing() throws {
        struct Refused: Error {}
        try withBucket("lock-store-shard-rewrite") { bucket in
            let original = lock(.compliance)
            let path = try writeShard(bucket, "k", versionId: "v1", lock: original)

            #expect(throws: Refused.self) {
                _ = try ErasureCodedObjectHandler.rewriteShardMetadata(at: path) {
                    $0.lock = nil
                    throw Refused()
                }
            }
            #expect(try ErasureCodedShardReader(path: path).header.objectMeta.lock == original)

            let updated = try ErasureCodedObjectHandler.rewriteShardMetadata(at: path) {
                $0.lock = original.changed { $0.legalHold = true }
            }
            #expect(updated.objectMeta.lock?.legalHold == true)
            #expect(try ErasureCodedShardReader(path: path).header.objectMeta.lock?.legalHold == true)
        }
    }
}
