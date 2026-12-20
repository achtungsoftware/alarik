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

struct ObjectMeta: Codable {
    var bucketName: String
    var key: String
    var size: Int
    var contentType: String
    var etag: String
    var metadata: [String: String] = [:]
    var updatedAt: Date

    var versionId: String?
    var isLatest: Bool = true
    var isDeleteMarker: Bool = false

    /// Tag-set for this specific version, or nil if untagged. Must stay Optional (not default
    /// to `[:]`) - Swift's synthesized Decodable doesn't fall back to a default value for a
    /// missing JSON key on a non-Optional property, only Optional properties get
    /// `decodeIfPresent` treatment. Required so objects written before this field existed keep
    /// decoding correctly from their on-disk `.obj` files.
    var tags: [String: String]?

    /// The flexible checksum stored with this object (algorithm + base64 value + type), or nil for
    /// objects uploaded without one. Optional for the same backward-compat reason as `tags` -
    /// objects written before this field existed must keep decoding from their on-disk `.obj`.
    var checksum: ObjectChecksum?

    /// Per-part detail for a multipart object, retained so GetObjectAttributes can report each
    /// part's size and checksum. Only populated for checksummed multipart uploads (keeps plain
    /// multipart metadata lean); nil for single-part objects.
    var parts: [ObjectPart]?

    /// Standard HTTP headers stored with the object and replayed on GET/HEAD (`Cache-Control`,
    /// `Content-Disposition`, `Content-Encoding`, `Content-Language`, `Expires`), keyed by
    /// lowercase header name. Optional for the same backward-compat reason as `tags`.
    var httpHeaders: [String: String]?

    /// `REPLICA` for a version written by another Alarik's bucket replication (it sends
    /// `x-alarik-replication-source`, see `S3Service.isReplicationWrite`). Replicas are never
    /// replicated onward, which is what keeps two buckets that replicate to each other from
    /// bouncing every version back and forth forever. Reported as `x-amz-replication-status`.
    var replicationStatus: String?

    /// Object Lock retention and legal hold of this version, or nil when it never had either.
    /// Optional for the same backward-compat reason as `tags`. Enforced where bytes are removed
    /// (`ObjectRemoval`), so every delete path answers to it.
    var lock: ObjectLockState?

    init(
        bucketName: String,
        key: String,
        size: Int,
        contentType: String,
        etag: String,
        metadata: [String: String] = [:],
        updatedAt: Date,
        versionId: String? = nil,
        isLatest: Bool = true,
        isDeleteMarker: Bool = false,
        tags: [String: String]? = nil,
        checksum: ObjectChecksum? = nil,
        parts: [ObjectPart]? = nil,
        httpHeaders: [String: String]? = nil,
        replicationStatus: String? = nil,
        lock: ObjectLockState? = nil
    ) {
        self.bucketName = bucketName
        self.key = key
        self.size = size
        self.contentType = contentType
        self.etag = etag
        self.metadata = metadata
        self.updatedAt = updatedAt
        self.versionId = versionId
        self.isLatest = isLatest
        self.isDeleteMarker = isDeleteMarker
        self.tags = tags
        self.checksum = checksum
        self.parts = parts
        self.httpHeaders = httpHeaders
        self.replicationStatus = replicationStatus
        self.lock = lock
    }

    /// Generates a new version ID (UUID without dashes)
    static func generateVersionId() -> String {
        UUID().uuidString.replacingOccurrences(of: "-", with: "").lowercased()
    }
}

/// One part of a completed multipart object, retained for GetObjectAttributes' ObjectParts.
struct ObjectPart: Codable, Equatable {
    var partNumber: Int
    var size: Int
    /// This part's base64 checksum in the object's algorithm, or nil if the part had none.
    var checksum: String?
}

struct ListBucketResult: Encodable {
    let name: String
    let prefix: String
    let marker: String?
    let nextMarker: String?
    let maxKeys: Int
    let delimiter: String?
    let encodingType: String?
    let isTruncated: Bool
    let contents: [ObjectEntry]
    let commonPrefixes: [CommonPrefix]

    enum CodingKeys: String, CodingKey {
        case name = "Name"
        case prefix = "Prefix"
        case marker = "Marker"
        case nextMarker = "NextMarker"
        case maxKeys = "MaxKeys"
        case delimiter = "Delimiter"
        case encodingType = "EncodingType"
        case isTruncated = "IsTruncated"
        case contents = "Contents"
        case commonPrefixes = "CommonPrefixes"
    }
}

struct ListBucketResultV2: Encodable {
    let name: String
    let prefix: String
    let startAfter: String?
    let continuationToken: String?
    let nextContinuationToken: String?
    let keyCount: Int
    let maxKeys: Int
    let delimiter: String?
    let encodingType: String?
    let isTruncated: Bool
    let contents: [ObjectEntry]
    let commonPrefixes: [CommonPrefix]

    enum CodingKeys: String, CodingKey {
        case name = "Name"
        case prefix = "Prefix"
        case startAfter = "StartAfter"
        case continuationToken = "ContinuationToken"
        case nextContinuationToken = "NextContinuationToken"
        case keyCount = "KeyCount"
        case maxKeys = "MaxKeys"
        case delimiter = "Delimiter"
        case encodingType = "EncodingType"
        case isTruncated = "IsTruncated"
        case contents = "Contents"
        case commonPrefixes = "CommonPrefixes"
    }
}

struct ObjectEntry: Encodable {
    let key: String
    let lastModified: String
    let etag: String
    let size: Int
    let storageClass: String
    /// Present in every V1 listing and in V2 with `fetch-owner=true`, as on S3.
    let owner: OwnerEntry?

    enum CodingKeys: String, CodingKey {
        case key = "Key"
        case lastModified = "LastModified"
        case etag = "ETag"
        case size = "Size"
        case storageClass = "StorageClass"
        case owner = "Owner"
    }
}

/// The bucket owner as S3 reports it: the owning user's id and username.
struct OwnerEntry: Encodable {
    let id: String
    let displayName: String

    enum CodingKeys: String, CodingKey {
        case id = "ID"
        case displayName = "DisplayName"
    }

    var xml: String {
        "<ID>\(id.xmlEscaped)</ID><DisplayName>\(displayName.xmlEscaped)</DisplayName>"
    }
}

struct CommonPrefix: Encodable {
    let prefix: String

    enum CodingKeys: String, CodingKey {
        case prefix = "Prefix"
    }
}

// API response DTO for object browser
import Vapor

extension ObjectMeta {
    struct ResponseDTO: Content {
        var key: String
        var size: Int
        var contentType: String
        var etag: String
        var lastModified: Date
        var isFolder: Bool = false
        var versionId: String?
        var isLatest: Bool?
        var isDeleteMarker: Bool?
        /// Object Lock state of this version, absent when it has none.
        var retentionMode: String?
        var retainUntil: Date?
        var legalHold: Bool?

        init(from meta: ObjectMeta) {
            self.key = meta.key
            self.size = meta.size
            self.contentType = meta.contentType
            self.etag = meta.etag
            self.lastModified = meta.updatedAt
            self.isFolder = false
            self.versionId = meta.versionId
            self.isLatest = meta.isLatest
            self.isDeleteMarker = meta.isDeleteMarker
            self.retentionMode = meta.lock?.retention?.mode.rawValue
            self.retainUntil = meta.lock?.retention?.retainUntil
            self.legalHold = meta.lock?.legalHold
        }

        init(folderKey: String) {
            self.key = folderKey
            self.size = 0
            self.contentType = "application/x-directory"
            self.etag = ""
            self.lastModified = Date()
            self.isFolder = true
            self.versionId = nil
            self.isLatest = nil
            self.isDeleteMarker = nil
        }
    }
}

struct ListVersionsResult: Encodable {
    let name: String
    let prefix: String
    let delimiter: String?
    let keyMarker: String?
    let versionIdMarker: String?
    let nextKeyMarker: String?
    let nextVersionIdMarker: String?
    let maxKeys: Int
    let isTruncated: Bool
    let versions: [VersionEntry]
    let deleteMarkers: [DeleteMarkerEntry]
    let commonPrefixes: [CommonPrefix]

    enum CodingKeys: String, CodingKey {
        case name = "Name"
        case prefix = "Prefix"
        case delimiter = "Delimiter"
        case keyMarker = "KeyMarker"
        case versionIdMarker = "VersionIdMarker"
        case nextKeyMarker = "NextKeyMarker"
        case nextVersionIdMarker = "NextVersionIdMarker"
        case maxKeys = "MaxKeys"
        case isTruncated = "IsTruncated"
        case versions = "Version"
        case deleteMarkers = "DeleteMarker"
        case commonPrefixes = "CommonPrefixes"
    }
}

struct VersionEntry: Encodable {
    let key: String
    let versionId: String
    let isLatest: Bool
    let lastModified: String
    let etag: String
    let size: Int
    let storageClass: String

    enum CodingKeys: String, CodingKey {
        case key = "Key"
        case versionId = "VersionId"
        case isLatest = "IsLatest"
        case lastModified = "LastModified"
        case etag = "ETag"
        case size = "Size"
        case storageClass = "StorageClass"
    }

    init(from meta: ObjectMeta) {
        self.key = meta.key
        self.versionId = meta.versionId ?? "null"
        self.isLatest = meta.isLatest
        self.lastModified = meta.updatedAt.iso8601String
        self.etag = "\"\(meta.etag)\""
        self.size = meta.size
        self.storageClass = "STANDARD"
    }
}

struct DeleteMarkerEntry: Encodable {
    let key: String
    let versionId: String
    let isLatest: Bool
    let lastModified: String

    enum CodingKeys: String, CodingKey {
        case key = "Key"
        case versionId = "VersionId"
        case isLatest = "IsLatest"
        case lastModified = "LastModified"
    }

    init(from meta: ObjectMeta) {
        self.key = meta.key
        self.versionId = meta.versionId ?? "null"
        self.isLatest = meta.isLatest
        self.lastModified = meta.updatedAt.iso8601String
    }
}

struct VersioningConfiguration: Codable {
    var status: String?

    enum CodingKeys: String, CodingKey {
        case status = "Status"
    }
}

enum VersioningStatus: String, Codable {
    case disabled = "Disabled"
    case enabled = "Enabled"
    case suspended = "Suspended"
}