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

/// The Object Lock API: the bucket's configuration (`?object-lock`) and a version's retention
/// and legal hold (`?retention`, `?legal-hold`). What these store is enforced elsewhere - by
/// the storage layer on every delete (`ObjectRemoval`) - so nothing here is a gate.
extension S3Controller {

    // MARK: - Bucket configuration

    /// Handles PUT /:bucketName?object-lock - enables Object Lock on the bucket and sets or
    /// clears its default retention. Needs versioning to be `Enabled` already, as on S3
    /// (verified against the Object Lock user guide); there is no request that turns it off
    /// again, so every later PUT can only change the default.
    func handleObjectLockConfigurationPut(req: Request, bucketName: String) async throws -> Response {
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)

        let bucket = try await fetchBucket(req: req, bucketName: bucketName)

        let xml = try await S3Service.collectBodyString(req: req)
        let configuration = try ObjectLockConfiguration.parse(xml: xml, requestId: req.id)

        guard bucket.versioningStatus == VersioningStatus.enabled.rawValue else {
            throw S3Error(
                status: .conflict, code: "InvalidBucketState",
                message: "Versioning must be 'Enabled' on the bucket to apply a Object Lock configuration",
                requestId: req.id)
        }

        bucket.objectLock = configuration
        try await bucket.save(app: req.application)

        await BucketObjectLockCache.shared.setConfiguration(for: bucketName, configuration: configuration)
        CacheInvalidationService.notify(
            app: req.application, cache: "bucketObjectLock", op: .upsert, key: bucketName)

        return S3Service.buildStandardResponse(status: .ok, requestId: req.id)
    }

    // MARK: - Retention

    /// Handles PUT /:bucket/:key?retention - sets, extends or (with an empty `<Retention/>`)
    /// clears the retention of one version. Whether the change is allowed is decided against
    /// the stored state inside the same key lock that writes it, so two racing requests cannot
    /// both pass a check the other has just invalidated. Auth and routing to the key's primary
    /// are already done by the caller (`handleObjectPut`).
    func handleObjectRetentionPut(
        req: Request, bucketName: String, key: String, peers: [ClusterNodeInfo]
    ) async throws -> Response {
        try await requireObjectLockBucket(req: req, bucketName: bucketName)

        let now = Date()
        let xml = try await S3Service.collectBodyString(req: req)
        let proposed = try ObjectRetention.parse(xml: xml, now: now, requestId: req.id)
        let bypassGovernance = ObjectLockRequest.bypassesGovernance(req.headers)
        let requestId = req.id

        try await rewriteLock(req: req, bucketName: bucketName, key: key, peers: peers) { lock in
            guard
                ObjectLockState.permitsRetentionChange(
                    from: lock.retention, to: proposed, bypassGovernance: bypassGovernance, at: now)
            else {
                throw ObjectLockService.denied(requestId: requestId)
            }
            return lock.changed(at: now) { $0.retention = proposed }
        }
        return S3Service.buildStandardResponse(status: .ok, requestId: req.id)
    }

    /// Handles GET /:bucket/:key?retention. 404 `NoSuchObjectLockConfiguration` when the
    /// version has no retention, including one whose governance retention was cleared.
    func handleObjectRetentionGet(req: Request, bucketName: String, key: String) async throws
        -> Response
    {
        switch try await lockForRead(req: req, bucketName: bucketName, key: key) {
        case .forwarded(let response):
            return response
        case .local(let lock):
            guard let retention = lock?.retention else {
                throw Self.noObjectLockConfiguration(requestId: req.id)
            }
            return S3Service.buildXMLResponse(data: Data(retention.toXML().utf8))
        }
    }

    // MARK: - Legal hold

    /// Handles PUT /:bucket/:key?legal-hold - places or lifts the legal hold of one version.
    /// Independent of any retention and never refused for a lock reason: whoever may call this
    /// may lift the hold (verified against the Object Lock user guide). Auth and routing are
    /// already done by the caller (`handleObjectPut`).
    func handleObjectLegalHoldPut(
        req: Request, bucketName: String, key: String, peers: [ClusterNodeInfo]
    ) async throws -> Response {
        try await requireObjectLockBucket(req: req, bucketName: bucketName)

        let now = Date()
        let xml = try await S3Service.collectBodyString(req: req)
        let status = try LegalHoldStatus.parse(xml: xml, requestId: req.id)

        try await rewriteLock(req: req, bucketName: bucketName, key: key, peers: peers) { lock in
            lock.changed(at: now) { $0.legalHold = status == .on }
        }
        return S3Service.buildStandardResponse(status: .ok, requestId: req.id)
    }

    /// Handles GET /:bucket/:key?legal-hold. 404 `NoSuchObjectLockConfiguration` when no hold
    /// was ever applied; a lifted one reads back as `OFF`.
    func handleObjectLegalHoldGet(req: Request, bucketName: String, key: String) async throws
        -> Response
    {
        switch try await lockForRead(req: req, bucketName: bucketName, key: key) {
        case .forwarded(let response):
            return response
        case .local(let lock):
            guard let legalHold = lock?.legalHold else {
                throw Self.noObjectLockConfiguration(requestId: req.id)
            }
            return S3Service.buildXMLResponse(data: Data(LegalHoldStatus(legalHold).toXML().utf8))
        }
    }

    // MARK: - Shared

    private enum LockRead {
        case forwarded(Response)
        case local(ObjectLockState?)
    }

    private func requireObjectLockBucket(req: Request, bucketName: String) async throws {
        guard
            try await ObjectLockService.configuration(
                app: req.application, bucketName: bucketName, requestId: req.id) != nil
        else {
            throw ObjectLockService.missingConfiguration(requestId: req.id)
        }
    }

    /// Applies `change` to the lock of the version the request names (the current one without
    /// `versionId`) and stores the result on every replica or shard. A delete marker has no
    /// lock to change.
    private func rewriteLock(
        req: Request, bucketName: String, key: String, peers: [ClusterNodeInfo],
        change: @escaping @Sendable (ObjectLockState) throws -> ObjectLockState
    ) async throws {
        let requestId = req.id
        _ = try await Self.rewriteObjectMetadata(
            req: req, bucketName: bucketName, key: key,
            versionId: req.query[String.self, at: "versionId"], peers: peers, requireQuorum: true
        ) { meta in
            guard !meta.isDeleteMarker else { throw Self.deleteMarkerHasNoLock(requestId: requestId) }
            meta.lock = try change(meta.lock ?? .unlocked)
        }
    }

    /// The lock of the version the request names, read on the key's primary: that is where
    /// every change to it is made (`handleObjectPut` pins `?retention`/`?legal-hold` there), so
    /// a read never reports a state a replica has not received yet.
    private func lockForRead(req: Request, bucketName: String, key: String) async throws -> LockRead {
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)
        try await requireObjectLockBucket(req: req, bucketName: bucketName)

        if let forwarded = try await forwardIfNeeded(
            req: req, bucketName: bucketName, key: key, requirePrimary: true)
        {
            return .forwarded(forwarded)
        }

        let versionId = req.query[String.self, at: "versionId"]
        let (_, _, responsible) = await ObjectRoutingService.erasureCodedReadPlacement(
            req: req, bucketName: bucketName, key: key)
        let meta = try await Self.resolveObjectMetaEitherFormat(
            req: req, bucketName: bucketName, key: key, versionId: versionId,
            responsible: responsible)
        if meta.isDeleteMarker {
            // The current version being a marker means the key is deleted; a marker named by
            // id exists but carries no lock.
            guard versionId != nil else {
                throw S3Error(
                    status: .notFound, code: "NoSuchKey",
                    message: "The specified key does not exist.", requestId: req.id)
            }
            throw Self.deleteMarkerHasNoLock(requestId: req.id)
        }
        return .local(meta.lock)
    }

    private static func deleteMarkerHasNoLock(requestId: String) -> S3Error {
        S3Error(
            status: .methodNotAllowed, code: "MethodNotAllowed",
            message: "The specified method is not allowed against this resource.",
            requestId: requestId)
    }

    private static func noObjectLockConfiguration(requestId: String) -> S3Error {
        S3Error(
            status: .notFound, code: "NoSuchObjectLockConfiguration",
            message: "The specified object does not have a ObjectLock configuration",
            requestId: requestId)
    }
}
