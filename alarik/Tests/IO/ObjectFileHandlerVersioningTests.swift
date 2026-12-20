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

@Suite("ObjectFileHandler Versioning Tests", .serialized)
struct ObjectFileHandlerVersioningTests {

    private func createTestMetadata(key: String = "test-file.txt") -> ObjectMeta {
        ObjectMeta(
            bucketName: "test-bucket",
            key: key,
            size: 1024,
            contentType: "text/plain",
            etag: "abc123",
            metadata: [:],
            updatedAt: Date()
        )
    }

    private func createTestData(_ content: String = "Test content") -> Data {
        content.data(using: .utf8)!
    }

    private func setupTestBucket() {
        let bucketURL = BucketHandler.bucketURL(for: "test-bucket")
        try? FileManager.default.createDirectory(
            at: bucketURL, withIntermediateDirectories: true)
    }

    private func cleanupTestBucket() {
        let bucketURL = BucketHandler.bucketURL(for: "test-bucket")
        try? FileManager.default.removeItem(at: bucketURL)
    }

    @Test("writeVersioned - Enabled versioning creates unique version ID")
    func testWriteVersionedEnabled() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()
        let data = createTestData("Version 1")

        let versionId = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: data,
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .enabled
        )

        // Version ID should be valid format (32 hex chars)
        #expect(versionId.count == 32)
        #expect(versionId.allSatisfy { $0.isHexDigit })
        #expect(versionId == versionId.lowercased())

        // File should exist at versioned path
        let versionedPath = ObjectFileHandler.versionedPath(
            for: "test-bucket", key: "test-file.txt", versionId: versionId)
        #expect(FileManager.default.fileExists(atPath: versionedPath))
    }

    @Test("writeVersioned - Multiple versions create unique IDs")
    func testWriteVersionedMultipleVersions() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()

        let versionId1 = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: createTestData("Version 1"),
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .enabled
        )

        let versionId2 = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: createTestData("Version 2"),
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .enabled
        )

        let versionId3 = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: createTestData("Version 3"),
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .enabled
        )

        // All version IDs should be unique
        #expect(versionId1 != versionId2)
        #expect(versionId2 != versionId3)
        #expect(versionId1 != versionId3)

        // All files should exist
        #expect(
            FileManager.default.fileExists(
                atPath: ObjectFileHandler.versionedPath(
                    for: "test-bucket", key: "test-file.txt", versionId: versionId1)))
        #expect(
            FileManager.default.fileExists(
                atPath: ObjectFileHandler.versionedPath(
                    for: "test-bucket", key: "test-file.txt", versionId: versionId2)))
        #expect(
            FileManager.default.fileExists(
                atPath: ObjectFileHandler.versionedPath(
                    for: "test-bucket", key: "test-file.txt", versionId: versionId3)))
    }

    @Test("writeVersioned - Suspended versioning uses null version ID")
    func testWriteVersionedSuspended() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()
        let data = createTestData("Suspended version")

        let versionId = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: data,
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .suspended
        )

        #expect(versionId == "null")

        // File should exist at null version path
        let nullVersionPath = ObjectFileHandler.versionedPath(
            for: "test-bucket", key: "test-file.txt", versionId: "null")
        #expect(FileManager.default.fileExists(atPath: nullVersionPath))
    }

    @Test("writeVersioned - Disabled versioning uses non-versioned path")
    func testWriteVersionedDisabled() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()
        let data = createTestData("Non-versioned content")

        let versionId = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: data,
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .disabled
        )

        #expect(versionId == "null")

        // File should exist at non-versioned path
        let normalPath = ObjectFileHandler.storagePath(for: "test-bucket", key: "test-file.txt")
        #expect(FileManager.default.fileExists(atPath: normalPath))
    }

    @Test("writeVersioned - Updates .latest pointer")
    func testWriteVersionedUpdatesLatestPointer() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()

        let versionId1 = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: createTestData("Version 1"),
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .enabled
        )

        // Check .latest pointer points to version 1
        let latestVersionId1 = try ObjectFileHandler.getLatestVersionId(
            bucketName: "test-bucket", key: "test-file.txt")
        #expect(latestVersionId1 == versionId1)

        // Add version 2
        let versionId2 = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: createTestData("Version 2"),
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .enabled
        )

        // Check .latest pointer updated to version 2
        let latestVersionId2 = try ObjectFileHandler.getLatestVersionId(
            bucketName: "test-bucket", key: "test-file.txt")
        #expect(latestVersionId2 == versionId2)
    }

    @Test("writeVersioned - Marks previous versions as not latest")
    func testWriteVersionedMarksPreviousNotLatest() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()

        let versionId1 = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: createTestData("Version 1"),
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .enabled
        )

        let versionId2 = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: createTestData("Version 2"),
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .enabled
        )

        // Read both versions
        let (meta1, _) = try ObjectFileHandler.read(
            from: ObjectFileHandler.versionedPath(
                for: "test-bucket", key: "test-file.txt", versionId: versionId1),
            loadData: false
        )
        let (meta2, _) = try ObjectFileHandler.read(
            from: ObjectFileHandler.versionedPath(
                for: "test-bucket", key: "test-file.txt", versionId: versionId2),
            loadData: false
        )

        #expect(meta1.isLatest == false)
        #expect(meta2.isLatest == true)
    }

    @Test("readVersion - Reads latest version by default")
    func testReadVersionLatestByDefault() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()

        _ = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: createTestData("Version 1"),
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .enabled
        )

        _ = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: createTestData("Latest Version"),
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .enabled
        )

        let (_, readData) = try ObjectFileHandler.readVersion(
            bucketName: "test-bucket",
            key: "test-file.txt",
            versionId: nil
        )

        #expect(readData != nil)
        #expect(String(data: readData!, encoding: .utf8) == "Latest Version")
    }

    @Test("readVersion - Reads specific version by ID")
    func testReadVersionSpecificById() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()

        let versionId1 = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: createTestData("First Version Content"),
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .enabled
        )

        _ = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: createTestData("Second Version Content"),
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .enabled
        )

        // Read specific version
        let (meta, readData) = try ObjectFileHandler.readVersion(
            bucketName: "test-bucket",
            key: "test-file.txt",
            versionId: versionId1
        )

        #expect(readData != nil)
        #expect(String(data: readData!, encoding: .utf8) == "First Version Content")
        #expect(meta.versionId == versionId1)
    }

    @Test("readVersion - Throws for non-existent version")
    func testReadVersionNonExistent() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()

        _ = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: createTestData("Some content"),
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .enabled
        )

        // Try to read non-existent version
        let fakeVersionId = "00000000000000000000000000000000"

        #expect(throws: (any Error).self) {
            _ = try ObjectFileHandler.readVersion(
                bucketName: "test-bucket",
                key: "test-file.txt",
                versionId: fakeVersionId
            )
        }
    }

    @Test("readVersion - Falls back to non-versioned path")
    func testReadVersionFallbackToNonVersioned() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        // Create non-versioned file directly
        let metadata = createTestMetadata()
        let data = createTestData("Non-versioned file")
        let path = ObjectFileHandler.storagePath(for: "test-bucket", key: "test-file.txt")
        try ObjectFileHandler.write(metadata: metadata, data: data, to: path)

        // Read without versionId should find it
        let (_, readData) = try ObjectFileHandler.readVersion(
            bucketName: "test-bucket",
            key: "test-file.txt",
            versionId: nil
        )

        #expect(readData != nil)
        #expect(String(data: readData!, encoding: .utf8) == "Non-versioned file")
    }

    @Test("listVersions - Returns all versions of a key")
    func testListVersionsAllVersions() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()

        _ = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: createTestData("V1"),
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .enabled
        )

        _ = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: createTestData("V2"),
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .enabled
        )

        _ = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: createTestData("V3"),
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .enabled
        )

        let versions = try ObjectFileHandler.listVersions(
            bucketName: "test-bucket", key: "test-file.txt")

        #expect(versions.count == 3)

        // Should be sorted by date descending (newest first)
        for i in 0..<versions.count - 1 {
            #expect(versions[i].updatedAt >= versions[i + 1].updatedAt)
        }
    }

    @Test("listVersions - Returns empty for non-existent key")
    func testListVersionsNonExistentKey() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let versions = try ObjectFileHandler.listVersions(
            bucketName: "test-bucket", key: "nonexistent.txt")

        #expect(versions.isEmpty)
    }

    @Test("listVersions - Includes non-versioned file")
    func testListVersionsIncludesNonVersioned() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        // Create non-versioned file
        let metadata = createTestMetadata()
        let data = createTestData("Non-versioned")
        let path = ObjectFileHandler.storagePath(for: "test-bucket", key: "test-file.txt")
        try ObjectFileHandler.write(metadata: metadata, data: data, to: path)

        let versions = try ObjectFileHandler.listVersions(
            bucketName: "test-bucket", key: "test-file.txt")

        #expect(versions.count == 1)
    }

    @Test("listAllVersions - Returns versions across multiple keys")
    func testListAllVersionsMultipleKeys() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let meta1 = createTestMetadata(key: "file1.txt")
        let meta2 = createTestMetadata(key: "file2.txt")

        _ = try ObjectFileHandler.writeVersioned(
            metadata: meta1,
            data: createTestData("File1 V1"),
            bucketName: "test-bucket",
            key: "file1.txt",
            versioningStatus: .enabled
        )

        _ = try ObjectFileHandler.writeVersioned(
            metadata: meta1,
            data: createTestData("File1 V2"),
            bucketName: "test-bucket",
            key: "file1.txt",
            versioningStatus: .enabled
        )

        _ = try ObjectFileHandler.writeVersioned(
            metadata: meta2,
            data: createTestData("File2 V1"),
            bucketName: "test-bucket",
            key: "file2.txt",
            versioningStatus: .enabled
        )

        let (versions, deleteMarkers, _, _, _, _) = try ObjectFileHandler.listAllVersions(
            bucketName: "test-bucket")

        #expect(versions.count == 3)
        #expect(deleteMarkers.count == 0)

        let keys = versions.map { $0.key }
        #expect(keys.filter { $0 == "file1.txt" }.count == 2)
        #expect(keys.filter { $0 == "file2.txt" }.count == 1)
    }

    @Test("listAllVersions - Respects prefix filter")
    func testListAllVersionsWithPrefix() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metaDocs = createTestMetadata(key: "docs/readme.txt")
        let metaImages = createTestMetadata(key: "images/photo.jpg")

        _ = try ObjectFileHandler.writeVersioned(
            metadata: metaDocs,
            data: createTestData("Doc content"),
            bucketName: "test-bucket",
            key: "docs/readme.txt",
            versioningStatus: .enabled
        )

        _ = try ObjectFileHandler.writeVersioned(
            metadata: metaImages,
            data: createTestData("Image content"),
            bucketName: "test-bucket",
            key: "images/photo.jpg",
            versioningStatus: .enabled
        )

        let (versions, _, _, _, _, _) = try ObjectFileHandler.listAllVersions(
            bucketName: "test-bucket", prefix: "docs/")

        #expect(versions.count == 1)
        #expect(versions.first?.key == "docs/readme.txt")
    }

    @Test("deleteVersion - Deletes specific version")
    func testDeleteVersionSpecific() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()

        let versionId1 = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: createTestData("V1"),
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .enabled
        )

        let versionId2 = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: createTestData("V2"),
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .enabled
        )

        // Delete version 1
        try ObjectFileHandler.deleteVersion(
            bucketName: "test-bucket", key: "test-file.txt", versionId: versionId1,
            removal: .delete(bypassGovernance: false))

        // Version 1 should be gone
        let path1 = ObjectFileHandler.versionedPath(
            for: "test-bucket", key: "test-file.txt", versionId: versionId1)
        #expect(!FileManager.default.fileExists(atPath: path1))

        // Version 2 should still exist
        let path2 = ObjectFileHandler.versionedPath(
            for: "test-bucket", key: "test-file.txt", versionId: versionId2)
        #expect(FileManager.default.fileExists(atPath: path2))
    }

    @Test("deleteVersion - Throws for non-existent version")
    func testDeleteVersionNonExistent() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        #expect(throws: (any Error).self) {
            try ObjectFileHandler.deleteVersion(
                bucketName: "test-bucket", key: "test-file.txt",
                versionId: "00000000000000000000000000000000",
                removal: .delete(bypassGovernance: false))
        }
    }

    @Test("createDeleteMarker - Creates delete marker")
    func testCreateDeleteMarker() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()

        _ = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: createTestData("Original"),
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .enabled
        )

        let deleteMarkerId = try ObjectFileHandler.createDeleteMarker(
            bucketName: "test-bucket", key: "test-file.txt")

        #expect(deleteMarkerId.versionId!.count == 32)

        // Delete marker should be the latest
        let latestVersionId = try ObjectFileHandler.getLatestVersionId(
            bucketName: "test-bucket", key: "test-file.txt")
        #expect(latestVersionId == deleteMarkerId.versionId)

        // Read delete marker and verify isDeleteMarker flag
        let (deleteMeta, _) = try ObjectFileHandler.read(
            from: ObjectFileHandler.versionedPath(
                for: "test-bucket", key: "test-file.txt", versionId: deleteMarkerId.versionId!),
            loadData: false
        )
        #expect(deleteMeta.isDeleteMarker == true)
        #expect(deleteMeta.isLatest == true)
    }

    @Test(
        "createNullVersionDeleteMarker - Only replaces the null version, real historical versions stay intact"
    )
    func testCreateNullVersionDeleteMarkerPreservesHistory() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        // Two real versions, created while versioning was enabled.
        let v1 = try ObjectFileHandler.writeVersioned(
            metadata: createTestMetadata(), data: createTestData("v1"),
            bucketName: "test-bucket", key: "test-file.txt", versioningStatus: .enabled)
        let v2 = try ObjectFileHandler.writeVersioned(
            metadata: createTestMetadata(), data: createTestData("v2"),
            bucketName: "test-bucket", key: "test-file.txt", versioningStatus: .enabled)

        // Versioning is now suspended, and the key is deleted with no explicit version ID -
        // exactly the S3-documented case that must only touch the "null" version.
        let marker = try ObjectFileHandler.createNullVersionDeleteMarker(
            bucketName: "test-bucket", key: "test-file.txt",
            removal: .delete(bypassGovernance: false))

        #expect(marker.versionId == "null")
        #expect(marker.isDeleteMarker == true)

        // Both real versions must still exist and still be readable by their actual version ID.
        let (v1Meta, v1Data) = try ObjectFileHandler.readVersion(
            bucketName: "test-bucket", key: "test-file.txt", versionId: v1)
        #expect(v1Data == createTestData("v1"))
        #expect(v1Meta.isDeleteMarker == false)

        let (v2Meta, v2Data) = try ObjectFileHandler.readVersion(
            bucketName: "test-bucket", key: "test-file.txt", versionId: v2)
        #expect(v2Data == createTestData("v2"))
        #expect(v2Meta.isDeleteMarker == false)

        // The delete marker is the latest version, and v1/v2 are correctly demoted, not deleted.
        let latestVersionId = try ObjectFileHandler.getLatestVersionId(
            bucketName: "test-bucket", key: "test-file.txt")
        #expect(latestVersionId == "null")
        #expect(v1Meta.isLatest == false)
        #expect(v2Meta.isLatest == false)

        let allVersions = try ObjectFileHandler.listVersions(
            bucketName: "test-bucket", key: "test-file.txt")
        #expect(Set(allVersions.map { $0.versionId }) == Set([v1, v2, "null"]))
    }

    @Test(
        "createNullVersionDeleteMarker - Overwrites a prior null version rather than stacking a new one"
    )
    func testCreateNullVersionDeleteMarkerOverwritesExistingNull() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        // A write under suspended versioning also uses "null" - simulates deleting an object
        // that was already re-created once since the last delete under suspended versioning.
        _ = try ObjectFileHandler.writeVersioned(
            metadata: createTestMetadata(), data: createTestData("current"),
            bucketName: "test-bucket", key: "test-file.txt", versioningStatus: .suspended)

        _ = try ObjectFileHandler.createNullVersionDeleteMarker(
            bucketName: "test-bucket", key: "test-file.txt",
            removal: .delete(bypassGovernance: false))

        let allVersions = try ObjectFileHandler.listVersions(
            bucketName: "test-bucket", key: "test-file.txt")
        // Exactly one "null" entry (the delete marker), not two.
        #expect(allVersions.count == 1)
        #expect(allVersions.first?.versionId == "null")
        #expect(allVersions.first?.isDeleteMarker == true)
    }

    @Test("isVersioned - Returns true for versioned objects")
    func testIsVersionedTrue() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()

        _ = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: createTestData("Content"),
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .enabled
        )

        #expect(
            ObjectFileHandler.isVersioned(bucketName: "test-bucket", key: "test-file.txt") == true)
    }

    @Test("isVersioned - Returns false for non-versioned objects")
    func testIsVersionedFalse() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()
        let data = createTestData("Content")
        let path = ObjectFileHandler.storagePath(for: "test-bucket", key: "test-file.txt")
        try ObjectFileHandler.write(metadata: metadata, data: data, to: path)

        #expect(
            ObjectFileHandler.isVersioned(bucketName: "test-bucket", key: "test-file.txt") == false)
    }

    @Test("isVersioned - Returns false for non-existent key")
    func testIsVersionedNonExistent() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        #expect(
            ObjectFileHandler.isVersioned(bucketName: "test-bucket", key: "nonexistent.txt")
                == false)
    }

    @Test("keyExistsVersioned - Returns true for versioned key")
    func testKeyExistsVersionedTrue() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()

        _ = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: createTestData("Content"),
            bucketName: "test-bucket",
            key: "test-file.txt",
            versioningStatus: .enabled
        )

        #expect(
            ObjectFileHandler.versionedKeyExists(bucketName: "test-bucket", key: "test-file.txt")
                == true)
    }

    @Test("keyExistsVersioned - Returns true for non-versioned key")
    func testKeyExistsVersionedNonVersionedTrue() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()
        let data = createTestData("Content")
        let path = ObjectFileHandler.storagePath(for: "test-bucket", key: "test-file.txt")
        try ObjectFileHandler.write(metadata: metadata, data: data, to: path)

        #expect(
            ObjectFileHandler.versionedKeyExists(bucketName: "test-bucket", key: "test-file.txt")
                == true)
    }

    @Test("keyExistsVersioned - Returns false for non-existent key")
    func testKeyExistsVersionedFalse() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        #expect(
            ObjectFileHandler.versionedKeyExists(bucketName: "test-bucket", key: "nonexistent.txt")
                == false)
    }

    @Test("versionedBasePath - Generates correct path")
    func testVersionedBasePath() {
        let basePath = ObjectFileHandler.versionedBasePath(for: "my-bucket", key: "folder/file.txt")

        #expect(basePath.contains("my-bucket"))
        #expect(basePath.contains("folder/file.txt.versions/"))
        #expect(basePath.hasSuffix("/"))
    }

    @Test("versionedPath - Generates correct path")
    func testVersionedPath() {
        let path = ObjectFileHandler.versionedPath(
            for: "my-bucket", key: "file.txt", versionId: "abc123")

        #expect(path.contains("my-bucket"))
        #expect(path.contains("file.txt.versions/"))
        #expect(path.contains("abc123.obj"))
        #expect(path.hasSuffix(".obj"))
    }

    @Test("latestPointerPath - Generates correct path")
    func testLatestPointerPath() {
        let path = ObjectFileHandler.latestPointerPath(for: "my-bucket", key: "file.txt")

        #expect(path.contains("my-bucket"))
        #expect(path.contains("file.txt.versions/"))
        #expect(path.contains(".latest"))
    }

    @Test("Path traversal prevention in key")
    func testPathTraversalPreventionInKey() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = ObjectMeta(
            bucketName: "test-bucket",
            key: "../../../etc/passwd",  // Malicious key
            size: 100,
            contentType: "text/plain",
            etag: "test",
            updatedAt: Date()
        )

        _ = try ObjectFileHandler.writeVersioned(
            metadata: metadata,
            data: createTestData("Malicious content"),
            bucketName: "test-bucket",
            key: "../../../etc/passwd",
            versioningStatus: .enabled
        )

        // File should be created in bucket directory, not outside
        let basePath = ObjectFileHandler.versionedBasePath(
            for: "test-bucket", key: "../../../etc/passwd")
        #expect(basePath.contains("test-bucket"))
        // Should have sanitized the path (removed ..)
    }

    @Test("generateVersionId - Creates valid hex string")
    func testGenerateVersionId() {
        let versionId = ObjectMeta.generateVersionId()

        #expect(versionId.count == 32)
        #expect(versionId.allSatisfy { $0.isHexDigit })
        #expect(versionId == versionId.lowercased())
        #expect(!versionId.contains("-"))
    }

    @Test("generateVersionId - Creates unique IDs")
    func testGenerateVersionIdUnique() {
        var ids = Set<String>()
        for _ in 0..<1000 {
            ids.insert(ObjectMeta.generateVersionId())
        }
        // All 1000 should be unique
        #expect(ids.count == 1000)
    }

    // MARK: - resolvePath

    @Test("resolvePath - Resolves to the latest version in a versioned bucket")
    func testResolvePathLatestVersionedObject() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()
        _ = try ObjectFileHandler.writeVersioned(
            metadata: metadata, data: createTestData("v1"),
            bucketName: "test-bucket", key: "test-file.txt", versioningStatus: .enabled)
        let secondVersionId = try ObjectFileHandler.writeVersioned(
            metadata: metadata, data: createTestData("v2"),
            bucketName: "test-bucket", key: "test-file.txt", versioningStatus: .enabled)

        let path = try ObjectFileHandler.resolvePath(
            bucketName: "test-bucket", key: "test-file.txt", versionId: nil)

        #expect(path == ObjectFileHandler.versionedPath(
            for: "test-bucket", key: "test-file.txt", versionId: secondVersionId))
    }

    @Test("resolvePath - Resolves to a specific version when versionId is given")
    func testResolvePathSpecificVersion() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()
        let firstVersionId = try ObjectFileHandler.writeVersioned(
            metadata: metadata, data: createTestData("v1"),
            bucketName: "test-bucket", key: "test-file.txt", versioningStatus: .enabled)
        _ = try ObjectFileHandler.writeVersioned(
            metadata: metadata, data: createTestData("v2"),
            bucketName: "test-bucket", key: "test-file.txt", versioningStatus: .enabled)

        let path = try ObjectFileHandler.resolvePath(
            bucketName: "test-bucket", key: "test-file.txt", versionId: firstVersionId)

        #expect(path == ObjectFileHandler.versionedPath(
            for: "test-bucket", key: "test-file.txt", versionId: firstVersionId))
    }

    @Test("resolvePath - Resolves to the plain path in a non-versioned bucket")
    func testResolvePathNonVersioned() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()
        let path = ObjectFileHandler.storagePath(for: "test-bucket", key: "test-file.txt")
        try ObjectFileHandler.write(metadata: metadata, data: createTestData("v1"), to: path)

        let resolved = try ObjectFileHandler.resolvePath(
            bucketName: "test-bucket", key: "test-file.txt", versionId: nil)

        #expect(resolved == path)
    }

    @Test("resolvePath - Returns nil for a key that doesn't exist")
    func testResolvePathNonExistentKey() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let resolved = try ObjectFileHandler.resolvePath(
            bucketName: "test-bucket", key: "missing.txt", versionId: nil)

        #expect(resolved == nil)
    }

    @Test("resolvePath - With no versionId, treats a delete marker latest version as not existing")
    func testResolvePathSkipsDeleteMarkerForCurrentLookup() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()
        _ = try ObjectFileHandler.writeVersioned(
            metadata: metadata, data: createTestData("v1"),
            bucketName: "test-bucket", key: "test-file.txt", versioningStatus: .enabled)
        _ = try ObjectFileHandler.createDeleteMarker(
            bucketName: "test-bucket", key: "test-file.txt")

        let resolved = try ObjectFileHandler.resolvePath(
            bucketName: "test-bucket", key: "test-file.txt", versionId: nil)

        #expect(resolved == nil)
    }

    @Test("resolvePath - An explicit versionId can still target a delete marker directly")
    func testResolvePathExplicitVersionIdCanTargetDeleteMarker() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()
        _ = try ObjectFileHandler.writeVersioned(
            metadata: metadata, data: createTestData("v1"),
            bucketName: "test-bucket", key: "test-file.txt", versioningStatus: .enabled)
        let deleteMarker = try ObjectFileHandler.createDeleteMarker(
            bucketName: "test-bucket", key: "test-file.txt")

        let resolved = try ObjectFileHandler.resolvePath(
            bucketName: "test-bucket", key: "test-file.txt", versionId: deleteMarker.versionId)

        #expect(resolved != nil)
    }

    // MARK: - Tags on versioned objects

    @Test("Tags set on one version do not appear on another version")
    func testTagsScopedToSpecificVersion() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        var firstMeta = createTestMetadata()
        firstMeta.tags = ["only-on-first": "true"]
        let firstVersionId = try ObjectFileHandler.writeVersioned(
            metadata: firstMeta, data: createTestData("v1"),
            bucketName: "test-bucket", key: "test-file.txt", versioningStatus: .enabled)

        let secondMeta = createTestMetadata()
        let secondVersionId = try ObjectFileHandler.writeVersioned(
            metadata: secondMeta, data: createTestData("v2"),
            bucketName: "test-bucket", key: "test-file.txt", versioningStatus: .enabled)

        let (readFirst, _) = try ObjectFileHandler.readVersion(
            bucketName: "test-bucket", key: "test-file.txt", versionId: firstVersionId,
            loadData: false)
        let (readSecond, _) = try ObjectFileHandler.readVersion(
            bucketName: "test-bucket", key: "test-file.txt", versionId: secondVersionId,
            loadData: false)

        #expect(readFirst.tags == ["only-on-first": "true"])
        #expect(readSecond.tags == nil)
    }

    @Test("Rewriting a version's metadata with new tags preserves its data and other fields")
    func testRewritingTagsPreservesDataAndMetadata() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        let metadata = createTestMetadata()
        let data = createTestData("unchanged content")
        let versionId = try ObjectFileHandler.writeVersioned(
            metadata: metadata, data: data,
            bucketName: "test-bucket", key: "test-file.txt", versioningStatus: .enabled)

        let path = try ObjectFileHandler.resolvePath(
            bucketName: "test-bucket", key: "test-file.txt", versionId: versionId)!
        let (readMeta, readData) = try ObjectFileHandler.read(from: path, loadData: true)

        var updatedMeta = readMeta
        updatedMeta.tags = ["env": "prod"]
        try ObjectFileHandler.write(metadata: updatedMeta, data: readData!, to: path)

        let (finalMeta, finalData) = try ObjectFileHandler.read(from: path, loadData: true)
        #expect(finalMeta.tags == ["env": "prod"])
        #expect(finalMeta.etag == metadata.etag)
        #expect(finalMeta.size == data.count)
        #expect(finalData == data)
    }

    @Test("Delete marker over a pre-versioning plain object hides it from listings and reads")
    func testDeleteMarkerHidesLegacyPlainObject() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }

        // Written before versioning was enabled: lives at the plain path, no .versions dir.
        let path = ObjectFileHandler.storagePath(for: "test-bucket", key: "legacy.txt")
        try ObjectFileHandler.write(
            metadata: createTestMetadata(key: "legacy.txt"), data: createTestData("v0"), to: path)
        try ObjectFileHandler.write(
            metadata: createTestMetadata(key: "other.txt"), data: createTestData("x"),
            to: ObjectFileHandler.storagePath(for: "test-bucket", key: "other.txt"))

        // Versioning enabled afterwards, then the key is deleted -> delete marker is the latest.
        _ = try ObjectFileHandler.createDeleteMarker(bucketName: "test-bucket", key: "legacy.txt")

        #expect(
            try ObjectFileHandler.readCurrentObject(
                bucketName: "test-bucket", key: "legacy.txt", loadData: false) == nil)

        let (folderView, _, _, _) = try ObjectFileHandler.listObjects(
            bucketName: "test-bucket", prefix: "", delimiter: "/")
        #expect(folderView.map(\.key) == ["other.txt"])

        let (recursive, _, _, _) = try ObjectFileHandler.listObjects(
            bucketName: "test-bucket", prefix: "", delimiter: nil)
        #expect(recursive.map(\.key) == ["other.txt"])
    }

    @Test("listAllVersions pages by position: every version once, newest first, markers resume correctly")
    func testListAllVersionsPaging() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }
        var ids: [String] = []
        for i in 0..<5 {
            ids.append(
                try ObjectFileHandler.writeVersioned(
                    metadata: createTestMetadata(key: "k.txt"), data: createTestData("v\(i)"),
                    bucketName: "test-bucket", key: "k.txt", versioningStatus: .enabled))
        }
        _ = try ObjectFileHandler.writeVersioned(
            metadata: createTestMetadata(key: "z.txt"), data: createTestData("z"),
            bucketName: "test-bucket", key: "z.txt", versioningStatus: .enabled)

        var collected: [String] = []
        var keyMarker: String?
        var versionIdMarker: String?
        var pages = 0
        repeat {
            let (versions, _, _, isTruncated, nextKey, nextVersion) = try ObjectFileHandler.listAllVersions(
                bucketName: "test-bucket", keyMarker: keyMarker, versionIdMarker: versionIdMarker,
                maxKeys: 2)
            collected.append(contentsOf: versions.compactMap(\.versionId))
            keyMarker = isTruncated ? nextKey : nil
            versionIdMarker = isTruncated ? nextVersion : nil
            pages += 1
        } while keyMarker != nil
        #expect(pages == 3)
        #expect(collected.count == 6)
        #expect(Set(collected).count == 6)
        // Newest version of k.txt comes first; the only version of z.txt comes last.
        #expect(collected.first == ids.last)
        #expect(collected.prefix(5).allSatisfy { ids.contains($0) })

        // A key marker alone resumes after the whole key.
        let (afterK, _, _, _, _, _) = try ObjectFileHandler.listAllVersions(
            bucketName: "test-bucket", keyMarker: "k.txt", maxKeys: 10)
        #expect(afterK.map(\.key) == ["z.txt"])
    }

    private func fileIdentity(_ path: String) throws -> (inode: Any?, modified: Date?) {
        let attributes = try FileManager.default.attributesOfItem(atPath: path)
        return (attributes[.systemFileNumber], attributes[.modificationDate] as? Date)
    }

    @Test("a new version leaves the older version's file untouched; the pointer alone decides IsLatest")
    func newVersionDoesNotRewriteOlderVersions() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }
        let key = "test-file.txt"

        let v1 = try ObjectFileHandler.writeVersioned(
            metadata: createTestMetadata(), data: createTestData("v1"),
            bucketName: "test-bucket", key: key, versioningStatus: .enabled)
        let v1Path = ObjectFileHandler.versionedPath(for: "test-bucket", key: key, versionId: v1)
        let before = try fileIdentity(v1Path)

        let v2 = try ObjectFileHandler.writeVersioned(
            metadata: createTestMetadata(), data: createTestData("v2"),
            bucketName: "test-bucket", key: key, versioningStatus: .enabled)
        _ = try ObjectFileHandler.createDeleteMarker(bucketName: "test-bucket", key: key)
        let v3 = try ObjectFileHandler.writeVersioned(
            metadata: createTestMetadata(), data: createTestData("v3"),
            bucketName: "test-bucket", key: key, versioningStatus: .enabled)

        // Three later writes, including a delete marker, never touched v1's file.
        let after = try fileIdentity(v1Path)
        #expect("\(before.inode ?? "")" == "\(after.inode ?? "")")
        #expect(before.modified == after.modified)

        // Yet every reader agrees on exactly one latest - the one the pointer names.
        #expect(try ObjectFileHandler.read(from: v1Path, loadData: false).0.isLatest == false)
        #expect(try ObjectFileHandler.readVersion(bucketName: "test-bucket", key: key, versionId: v2).0.isLatest == false)
        #expect(try ObjectFileHandler.readVersion(bucketName: "test-bucket", key: key, versionId: v3).0.isLatest == true)
        let chain = try ObjectFileHandler.listVersions(bucketName: "test-bucket", key: key)
        #expect(chain.filter(\.isLatest).map(\.versionId) == [v3])

        // Moving the pointer is all it takes to change the answer.
        try ObjectFileHandler.updateLatestPointer(bucketName: "test-bucket", key: key, versionId: v1)
        #expect(try ObjectFileHandler.read(from: v1Path, loadData: false).0.isLatest == true)
        #expect(try ObjectFileHandler.listVersions(bucketName: "test-bucket", key: key).filter(\.isLatest).map(\.versionId) == [v1])
        let (listed, _, _, _) = try ObjectFileHandler.listObjects(bucketName: "test-bucket")
        #expect(listed.map(\.versionId) == [v1])
        #expect(listed.first?.isLatest == true)
    }

    @Test("deleting the current version repoints to the survivor without rewriting it")
    func deletingLatestRepointsWithoutRewrite() throws {
        setupTestBucket()
        defer { cleanupTestBucket() }
        let key = "test-file.txt"
        let v1 = try ObjectFileHandler.writeVersioned(
            metadata: createTestMetadata(), data: createTestData("v1"),
            bucketName: "test-bucket", key: key, versioningStatus: .enabled)
        let v2 = try ObjectFileHandler.writeVersioned(
            metadata: createTestMetadata(), data: createTestData("v2"),
            bucketName: "test-bucket", key: key, versioningStatus: .enabled)
        let v1Path = ObjectFileHandler.versionedPath(for: "test-bucket", key: key, versionId: v1)
        let before = try fileIdentity(v1Path)

        try ObjectFileHandler.deleteVersion(
            bucketName: "test-bucket", key: key, versionId: v2,
            removal: .delete(bypassGovernance: false))

        #expect(try ObjectFileHandler.getLatestVersionId(bucketName: "test-bucket", key: key) == v1)
        let after = try fileIdentity(v1Path)
        #expect("\(before.inode ?? "")" == "\(after.inode ?? "")")
        #expect(before.modified == after.modified)
        let (current, data) = try ObjectFileHandler.readVersion(bucketName: "test-bucket", key: key, versionId: nil)
        #expect(current.versionId == v1 && current.isLatest == true)
        #expect(data == createTestData("v1"))

        // The last version gone: no pointer, no current object.
        try ObjectFileHandler.deleteVersion(
            bucketName: "test-bucket", key: key, versionId: v1,
            removal: .delete(bypassGovernance: false))
        #expect(try ObjectFileHandler.getLatestVersionId(bucketName: "test-bucket", key: key) == nil)
        #expect(try ObjectFileHandler.readCurrentObject(bucketName: "test-bucket", key: key, loadData: false) == nil)
    }
}
