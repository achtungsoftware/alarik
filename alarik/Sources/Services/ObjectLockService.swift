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
import Vapor

/// What the S3 handlers and the console share about Object Lock: deciding the lock a new version
/// starts with, and reporting a version's lock on GET/HEAD. Enforcement is not here - a locked
/// version is refused deletion by the storage layer itself (`ObjectRemoval`).
enum ObjectLockService {
    /// The bucket's Object Lock configuration for a write, or nil when it has none.
    ///
    /// Fails closed: a node that cannot read the bucket record right now does not know whether
    /// the bucket has a default retention, and guessing "none" would store a version the bucket
    /// promised to protect without any protection. The write is refused as retryable instead.
    static func configuration(app: Application, bucketName: String, requestId: String) async throws
        -> ObjectLockConfiguration?
    {
        switch await BucketObjectLockCache.shared.resolveDistinguishing(app: app, key: bucketName) {
        case .found(let entry):
            return entry.configuration
        case .absent:
            return nil
        case .unavailable:
            throw S3Error(
                status: .serviceUnavailable, code: "ServiceUnavailable",
                message: "Could not read this bucket's Object Lock configuration right now - please retry.",
                requestId: requestId)
        }
    }

    /// Everything that decides the lock of a version about to be written, resolved before its
    /// body is read so a request that cannot be honoured fails without paying for the upload.
    struct NewVersionLock: Sendable {
        /// What the request asks for (`x-amz-object-lock-*`), if anything.
        let request: ObjectLockRequest?
        /// The bucket's configuration; nil when it has no Object Lock.
        let bucket: ObjectLockConfiguration?

        /// No Object Lock on the bucket, nothing asked for.
        static let none = NewVersionLock(request: nil, bucket: nil)

        var setsRetention: Bool {
            bucket != nil && (request?.retention != nil || bucket?.defaultRetention != nil)
        }

        /// The lock the version starts with, its default retention counted from `createdAt`.
        func state(createdAt: Date) -> ObjectLockState? {
            ObjectLockState.forNewObject(request: request, bucket: bucket, createdAt: createdAt)
        }
    }

    /// Lock headers sent to a bucket without Object Lock are an error rather than ignored - the
    /// client would otherwise believe the object is protected.
    ///
    /// `requiresChecksum`: S3 only stores a version under retention when the upload carried an
    /// integrity check for its body (verified against the PutObject API reference) - what gets
    /// locked cannot be re-uploaded over, so it had better be what the client sent. Applies to
    /// PutObject; a copy or a multipart completion has no body of its own to check.
    static func newVersionLock(req: Request, bucketName: String, requiresChecksum: Bool) async throws
        -> NewVersionLock
    {
        let request = try ObjectLockRequest.parse(headers: req.headers, requestId: req.id)
        let bucket = try await configuration(
            app: req.application, bucketName: bucketName, requestId: req.id)
        if request != nil, bucket == nil {
            throw missingConfiguration(requestId: req.id)
        }
        let lock = NewVersionLock(request: request, bucket: bucket)
        if requiresChecksum, lock.setsRetention, !carriesBodyChecksum(req) {
            throw S3Error(
                status: .badRequest, code: "InvalidRequest",
                message:
                    "Content-MD5 OR x-amz-checksum- HTTP header is required for Put Object requests with Object Lock parameters",
                requestId: req.id)
        }
        return lock
    }

    /// Whether the request lets the server verify its body: `Content-MD5`, a flexible checksum
    /// header, or one announced as an aws-chunked trailer. All three are validated while the
    /// body is spooled. Replication arriving from another Alarik is exempt - it copies a version
    /// the source already verified, and must not be refused by a destination's default retention.
    private static func carriesBodyChecksum(_ req: Request) -> Bool {
        if S3Service.isReplicationWrite(req) { return true }
        if req.headers.first(name: "Content-MD5") != nil { return true }
        if req.headers.contains(where: { $0.name.lowercased().hasPrefix("x-amz-checksum-") }) {
            return true
        }
        return req.headers.first(name: "x-amz-trailer")?.lowercased().contains("x-amz-checksum-") == true
    }

    static func missingConfiguration(requestId: String) -> S3Error {
        S3Error(
            status: .badRequest, code: "InvalidRequest",
            message: "Bucket is missing Object Lock Configuration", requestId: requestId)
    }

    /// The error of every change Object Lock refuses.
    static func denied(requestId: String) -> S3Error {
        S3Error(
            status: .forbidden, code: "AccessDenied", message: ObjectLockState.deniedMessage,
            requestId: requestId)
    }

    /// Adds `x-amz-object-lock-*` to a GET/HEAD response for the bucket's owner. S3 returns them
    /// only to a caller allowed to read the retention and legal hold (verified against the
    /// HeadObject API reference); here that is the owner, never an anonymous or foreign reader
    /// of a public bucket. An unlocked version - nearly every one - costs nothing: the ownership
    /// lookup only runs when there is something to report.
    static func addLockHeaders(
        to response: Response, meta: ObjectMeta, req: Request, bucketName: String,
        authInfo: S3AuthInfo?
    ) async {
        guard let lock = meta.lock, let authInfo,
            lock.retention != nil || lock.legalHold != nil
        else { return }
        guard
            case .found(true) = await AccessKeyBucketMapCache.shared.accessDecision(
                app: req.application, accessKey: authInfo.accessKey, bucket: bucketName)
        else { return }
        addLockHeaders(lock, to: &response.headers)
    }

    /// The same headers for a caller already known to own the bucket.
    static func addLockHeaders(_ lock: ObjectLockState?, to headers: inout HTTPHeaders) {
        guard let lock else { return }
        if let retention = lock.retention {
            headers.replaceOrAdd(name: ObjectLockRequest.modeHeader, value: retention.mode.rawValue)
            headers.replaceOrAdd(
                name: ObjectLockRequest.retainUntilHeader, value: retention.retainUntilString)
        }
        if let legalHold = lock.legalHold {
            headers.replaceOrAdd(
                name: ObjectLockRequest.legalHoldHeader, value: LegalHoldStatus(legalHold).rawValue)
        }
    }
}
