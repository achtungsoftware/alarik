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

import Vapor
import XMLCoder

struct S3Controller: RouteCollection {
    func boot(routes: any RoutesBuilder) throws {
        routes.get(use: self.listBuckets)

        // S3 "Path Style" routes: /:bucketName
        let bucketRoute = routes.grouped(":bucketName")

        // Bucket Operations
        bucketRoute.put(use: self.handleBucketPut)
        bucketRoute.delete(use: self.handleBucketDelete)
        bucketRoute.on(.HEAD, use: self.handleBucketHead)
        bucketRoute.get(use: self.handleBucketGet)
        bucketRoute.post(use: self.handleBucketPost)

        bucketRoute.on(.HEAD, "**", use: self.handleObjectHead)
        bucketRoute.get("**", use: self.handleObjectGet)
        // `body: .stream`: object payloads are spooled to disk by StreamingBodySpooler with
        // bounded memory instead of being buffered whole by Vapor. Subresource PUTs routed
        // through the same handler (tagging etc.) still buffer via collectBody*, which also
        // performs the payload-hash check the SigV4 validator defers for unbuffered bodies.
        bucketRoute.on(.PUT, "**", body: .stream, use: self.handleObjectPut)
        bucketRoute.post("**", use: self.handleObjectPost)
        bucketRoute.delete("**", use: self.handleObjectDelete)
    }

    /// Fetches a bucket by name or throws the standard `NoSuchBucket` error - the same
    /// 404 shape needed by every bucket subresource handler (policy/tagging/lifecycle/public
    /// access block) once authentication has already established the caller may act on it.
    func fetchBucket(req: Request, bucketName: String) async throws -> Bucket {
        guard let bucket = try await Bucket.find(app: req.application, name: bucketName) else {
            throw S3Error(
                status: .notFound, code: "NoSuchBucket",
                message: "The specified bucket does not exist.", requestId: req.id)
        }
        return bucket
    }

    @Sendable
    func handleBucketGet(req: Request) async throws -> Response {
        let bucketName = try S3Service.extractBucketName(from: req)

        try await S3Service.verifyBucketExists(
            bucketName, app: req.application, requestId: req.id)

        let query = req.url.query ?? ""
        let queryNames = S3Service.queryParameterNames(from: query)

        // Handle ?uploads - list multipart uploads (always requires strict auth - not in the
        // public-access whitelist). Exact parameter-name match: a plain ListObjects call with
        // e.g. ?prefix=uploads/2024/photo.jpg must never be misrouted here just because the
        // *value* of an unrelated parameter contains the word "uploads".
        if queryNames.contains("uploads") {
            _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)
            return try await handleListMultipartUploads(req: req, bucketName: bucketName)
        }

        // Handle ?versions - list object versions (always requires strict auth)
        let isListVersions = queryNames.contains("versions")
        if isListVersions {
            _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)
            return try await handleListVersions(req: req, bucketName: bucketName)
        }

        // Handle subresource queries (location, policy, versioning config) - always requires
        // strict auth. The bucket is only fetched here (not unconditionally up front) since
        // it's only needed by the ?versioning/?policy responses - no need to read the record for
        // every plain ListObjects call, anonymous or not.
        let shouldHandle = S3Service.shouldHandleSubresource(query: query)
        if shouldHandle {
            _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)
            let bucket = try await Bucket.find(app: req.application, name: bucketName)
            if let response = try await S3Service.handleSubresourceQuery(
                query: query, req: req, bucket: bucket)
            {
                return response
            }
        }

        // Plain ListObjects/ListObjectsV2 - the only bucket-level action eligible for anonymous
        // access, via a bucket policy granting s3:ListBucket
        _ = try await S3Service.authenticateOrAuthorizePublic(
            req: req, bucketName: bucketName, action: .listBucket, key: nil)

        let params = try S3Service.parseListObjectsParams(from: req, bucketName: bucketName)

        let (objects, commonPrefixes, isTruncated, nextMarker) =
            try await ClusterListingService.listObjects(
                req: req,
                bucketName: params.bucketName,
                prefix: params.prefix,
                delimiter: params.delimiter,
                maxKeys: params.maxKeys,
                marker: params.marker
            )

        // Owner costs two metadata reads, so only when the response carries it.
        let owner =
            (!params.isV2 || params.fetchOwner)
            ? await S3Service.bucketOwner(app: req.application, bucketName: bucketName) : nil

        // listObjects already returns the latest version of each object and filters delete markers
        let xmlData = try S3Service.buildListObjectsResponse(
            params: params,
            objects: objects,
            commonPrefixes: commonPrefixes,
            isTruncated: isTruncated,
            nextMarker: nextMarker,
            owner: owner
        )

        return S3Service.buildXMLResponse(data: xmlData)
    }

    /// Handles GET /:bucketName?versions - list all object versions
    @Sendable
    private func handleListVersions(req: Request, bucketName: String) async throws -> Response {
        let prefix = req.query[String.self, at: "prefix"] ?? ""
        let delimiter = req.query[String.self, at: "delimiter"]
        let keyMarker = req.query[String.self, at: "key-marker"]
        let versionIdMarker = req.query[String.self, at: "version-id-marker"]
        let maxKeys = try S3Service.listLimit(from: req, name: "max-keys")

        let (
            versions, deleteMarkers, commonPrefixes, isTruncated, nextKeyMarker, nextVersionIdMarker
        ) =
            try await ClusterListingService.listAllVersions(
                req: req,
                bucketName: bucketName,
                prefix: prefix,
                delimiter: delimiter,
                keyMarker: keyMarker,
                versionIdMarker: versionIdMarker,
                maxKeys: maxKeys
            )

        let xmlData = try S3Service.buildListVersionsResponse(
            bucketName: bucketName,
            prefix: prefix,
            delimiter: delimiter,
            keyMarker: keyMarker,
            versionIdMarker: versionIdMarker,
            maxKeys: maxKeys,
            versions: versions,
            deleteMarkers: deleteMarkers,
            commonPrefixes: commonPrefixes,
            isTruncated: isTruncated,
            nextKeyMarker: nextKeyMarker,
            nextVersionIdMarker: nextVersionIdMarker
        )

        return S3Service.buildXMLResponse(data: xmlData)
    }

    @Sendable
    func handleBucketHead(req: Request) async throws -> Response {
        let bucketName = try S3Service.extractBucketName(from: req)
        try await S3Service.verifyBucketExists(
            bucketName, app: req.application, requestId: req.id)
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)
        let response = S3Service.buildStandardResponse(status: .ok, requestId: req.id)
        // S3 always reports the bucket's region via this header on HeadBucket, regardless
        // of the LocationConstraint XML quirk for us-east-1 (verified against the
        // HeadBucket/GetBucketLocation API references).
        response.headers.replaceOrAdd(name: "x-amz-bucket-region", value: AlarikRegion.resolve())
        return response
    }

    /// Read-only cluster routing check for handlers that only ever need the forward-or-not
    /// answer (no local write, so no `peers` to carry forward for replication) - HEAD, tagging
    /// GET, plain object GET, and (with `requirePrimary: true`) ListParts. Returns the forwarded
    /// response when this node isn't responsible for `key`; `nil` means serve locally.
    func forwardIfNeeded(
        req: Request, bucketName: String, key: String, requirePrimary: Bool = false
    ) async throws
        -> Response?
    {
        let decision =
            requirePrimary
            ? await ObjectRoutingService.multipartRoutingDecision(
                req: req, bucketName: bucketName, key: key)
            : await ObjectRoutingService.routingDecision(req: req, bucketName: bucketName, key: key)
        guard case .forward(let candidates) = decision else {
            return nil
        }
        return try await ClusterForwardingClient.forward(req: req, candidates: candidates)
    }

    /// The on-disk path of *whatever* EC shard this node actually holds for (bucketName, key,
    /// effective version) - `nil` when EC isn't configured or this node holds no shard for it.
    /// Crucially index-agnostic: after any membership change a node can hold a shard whose index
    /// no longer equals its current HRW rank, so this discovers what's on disk
    /// (`locallyHeldShardIndices`) rather than computing an own-rank path that would miss a
    /// drifted shard and wrongly report the object as absent.
    private static func localHeldShardPath(
        req: Request, bucketName: String, key: String, versionId: String?
    ) -> String? {
        guard req.application.storage[ClusterErasureCodingConfigKey.self] != nil else { return nil }

        let effectiveVersionId: String?
        if let versionId {
            effectiveVersionId = versionId
        } else if ObjectFileHandler.isVersioned(bucketName: bucketName, key: key) {
            effectiveVersionId = try? ObjectFileHandler.getLatestVersionId(
                bucketName: bucketName, key: key)
        } else {
            effectiveVersionId = nil
        }

        let held = ErasureCodedObjectHandler.locallyHeldShardIndices(
            bucketName: bucketName, key: key, versionId: effectiveVersionId)
        guard let index = held.first else { return nil }

        return ErasureCodedObjectHandler.shardPath(
            bucketName: bucketName, key: key, versionId: effectiveVersionId, shardIndex: index)
    }

    /// Whether this node holds a local EC shard for (bucketName, key, versionId) right now -
    /// used by read-side handlers to decide whether the legacy top-3 forward check even applies
    /// (a real shard holder outside the legacy top-3 - always possible once k+m > 3 - must never
    /// be redirected away from data it actually has).
    static func hasLocalECShard(
        req: Request, bucketName: String, key: String, versionId: String?,
        responsible: [ClusterNodeInfo]
    ) async -> Bool {
        (try? await S3Service.offloadBlockingIO(req) {
            localHeldShardPath(req: req, bucketName: bucketName, key: key, versionId: versionId) != nil
        }) ?? false
    }

    /// Whether any responsible peer holds a shard for (bucketName, key, effectiveVersionId) -
    /// cluster-wide EC detection for the narrow window where this coordinating node is responsible
    /// but doesn't itself hold a shard yet (mid-reindex, or it just gained a rank). Without this,
    /// such a GET would fall through to the plain path and wrongly 404 an object that plainly
    /// exists on peers. Probed in parallel; only invoked on a local miss, so a plain object (which
    /// resolves locally or forwards via the top-3 path) never pays for it.
    static func anyPeerHoldsShard(
        req: Request, responsible: [ClusterNodeInfo], selfNodeId: UUID,
        bucketName: String, key: String, versionId: String?
    ) async -> Bool {
        await withTaskGroup(of: Bool.self) { group in
            for node in responsible where node.id != selfNodeId {
                group.addTask {
                    let held = await ClusterReplicationClient.heldShards(
                        app: req.application, node: node, bucketName: bucketName, key: key,
                        versionId: versionId)
                    return !(held ?? []).isEmpty
                }
            }
            for await holds in group where holds {
                group.cancelAll()
                return true
            }
            return false
        }
    }

    /// Resolves an object's `ObjectMeta` for HEAD-shaped handlers, EC-aware: reads whatever EC
    /// shard this node holds (header only, no stripe data touched), falling through to the plain
    /// `.obj` path unchanged when the target isn't erasure-coded here. Throws `NoSuchKey` when
    /// found by neither format. `static`, not instance-private - reused by
    /// `InternalBucketController`/`SharedLinkController` (`S3Controller` has no stored state).
    static func resolveObjectMetaEitherFormat(
        req: Request, bucketName: String, key: String, versionId: String?,
        responsible: [ClusterNodeInfo]
    ) async throws -> ObjectMeta {
        // Everything local - shard header, versioned `.obj`, plain `.obj` - is disk IO, so it
        // runs on the IO pool as one step rather than on the request executor.
        let localMeta: ObjectMeta? = try await S3Service.offloadBlockingIO(req) {
            if let localShardPath = localHeldShardPath(
                req: req, bucketName: bucketName, key: key, versionId: versionId)
            {
                return try ErasureCodedShardReader(path: localShardPath).header.objectMeta
            }
            if let (meta, _) = try? ObjectFileHandler.readVersion(
                bucketName: bucketName, key: key, versionId: versionId, loadData: false)
            {
                return meta
            }
            let path = ObjectFileHandler.storagePath(for: bucketName, key: key)
            guard ObjectFileHandler.keyExists(for: bucketName, key: key, path: path) else { return nil }
            return try ObjectFileHandler.read(from: path, loadData: false).0
        }
        if let localMeta { return localMeta }

        // Nothing local in either format - before concluding 404, ask responsible peers for a
        // shard header (cheap, header-only). Covers the fresh-write straggler window: this node
        // is responsible but hasn't received its shard yet, while peers already hold the object.
        // Parallel, first hit wins.
        if let clusterConfig = req.application.storage[ClusterConfigurationKey.self],
            req.application.storage[ClusterErasureCodingConfigKey.self] != nil,
            let peerMeta = await withTaskGroup(
                of: ObjectMeta?.self, returning: ObjectMeta?.self, body: { group in
                for node in responsible where node.id != clusterConfig.nodeId {
                    group.addTask {
                        await ClusterReplicationClient.fetchShardMeta(
                            app: req.application, node: node, bucketName: bucketName,
                            key: key, versionId: versionId)
                    }
                }
                for await meta in group where meta != nil {
                    group.cancelAll()
                    return meta
                }
                return nil
            })
        {
            return peerMeta
        }
        throw S3Error(
            status: .notFound, code: "NoSuchKey",
            message: "The specified key does not exist.", requestId: req.id)
    }

    @Sendable
    func handleObjectHead(req: Request) async throws -> Response {
        let bucketName = try S3Service.extractBucketName(from: req)
        let keyPath = try S3Service.extractObjectKey(from: req)

        try await S3Service.verifyBucketExists(
            bucketName, app: req.application, requestId: req.id)

        // Check for versionId query parameter
        let versionId = req.query[String.self, at: "versionId"]

        let authInfo = try await S3Service.authenticateOrAuthorizePublic(
            req: req, bucketName: bucketName,
            action: versionId != nil ? .getObjectVersion : .getObject, key: keyPath)

        // EC-aware locality - see handleObjectGet's identical reasoning; replaces
        // forwardIfNeeded's plain top-3 check entirely for this handler.
        let (isLocal, candidates, responsible) =
            await ObjectRoutingService.erasureCodedReadPlacement(
                req: req, bucketName: bucketName, key: keyPath)
        if !isLocal {
            return try await ClusterForwardingClient.forward(req: req, candidates: candidates)
        }

        // isLocal above only proves membership in the *wider* top-(k+m) set - when k+m > 3 a
        // node can be in that set without holding a legacy plain replica, so a plain (non-EC)
        // object with no local EC shard still needs the legacy top-3 forward. Only forward when
        // there's genuinely no local EC shard to serve.
        if !(await Self.hasLocalECShard(
            req: req, bucketName: bucketName, key: keyPath, versionId: versionId,
            responsible: responsible)),
            let forwarded = try await forwardIfNeeded(req: req, bucketName: bucketName, key: keyPath)
        {
            return forwarded
        }

        let meta = try await Self.resolveObjectMetaEitherFormat(
            req: req, bucketName: bucketName, key: keyPath, versionId: versionId,
            responsible: responsible)

        // Check if latest version is a delete marker (object is "deleted")
        if meta.isDeleteMarker && versionId == nil {
            throw S3Error(
                status: .notFound, code: "NoSuchKey",
                message: "The specified key does not exist.", requestId: req.id)
        }

        // Validate conditional request headers
        try S3Service.validateConditionalHeaders(req: req, meta: meta)

        let partSelection = try S3Service.partSelection(req: req, meta: meta)
        let response = S3Service.buildVersionedObjectMetadataResponse(
            meta: meta, range: partSelection?.range)
        if let partSelection {
            response.headers.replaceOrAdd(
                name: S3Service.partsCountHeader, value: String(partSelection.partsCount))
        }
        S3Service.addChecksumHeadersIfRequested(req: req, meta: meta, to: response)
        await ObjectLockService.addLockHeaders(
            to: response, meta: meta, req: req, bucketName: bucketName, authInfo: authInfo)
        return response
    }

    // GET / (List all buckets)
    @Sendable
    func listBuckets(req: Request) async throws -> Response {
        let key = try await S3Service.parseAndAuthenticateWithDB(req: req)
        let userId = key.userId

        let buckets = await Bucket.all(app: req.application).filter { $0.userId == userId }

        let xmlData: Data = try ListAllMyBucketsResultDTO.s3XMLContainer(buckets)
        return S3Service.buildXMLResponse(data: xmlData)
    }

    // PUT /:bucketName
    @Sendable
    func handleBucketPut(req: Request) async throws -> Response {
        let bucketName = try S3Service.extractBucketName(from: req)
        let query = req.url.query ?? ""
        let queryNames = S3Service.queryParameterNames(from: query)

        // Handle PUT ?versioning
        if queryNames.contains("versioning") {
            return try await handleVersioningPut(req: req, bucketName: bucketName)
        }

        // Handle PUT ?policy
        if queryNames.contains("policy") {
            return try await handleBucketPolicyPut(req: req, bucketName: bucketName)
        }

        // Handle PUT ?publicAccessBlock
        if queryNames.contains("publicaccessblock") {
            return try await handlePublicAccessBlockPut(req: req, bucketName: bucketName)
        }

        // Handle PUT ?tagging
        if queryNames.contains("tagging") {
            return try await handleBucketTaggingPut(req: req, bucketName: bucketName)
        }

        // Handle PUT ?lifecycle
        if queryNames.contains("lifecycle") {
            return try await handleLifecyclePut(req: req, bucketName: bucketName)
        }

        // Handle PUT ?cors
        if queryNames.contains("cors") {
            return try await handleCORSPut(req: req, bucketName: bucketName)
        }

        // Handle PUT ?object-lock
        if queryNames.contains("object-lock") {
            return try await handleObjectLockConfigurationPut(req: req, bucketName: bucketName)
        }

        // PUT ?notification - Alarik's webhook rules target http(s) URLs, not the SNS/SQS/Lambda
        // ARNs the S3 XML format carries, so there's nothing meaningful an S3 client could PUT
        // here. Managed via the console / internal API instead (GET ?notification still works).
        if queryNames.contains("notification") {
            _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)
            throw S3Error(
                status: .notImplemented, code: "NotImplemented",
                message:
                    "Configuring bucket notifications via the S3 API is not supported. Manage webhooks through the Alarik console or internal API.",
                requestId: req.id)
        }

        // PUT ?replication - AWS's ReplicationConfiguration XML has no field for target
        // credentials, which Alarik's model requires (see ReplicationTarget) - so there's
        // nothing meaningful an S3 client could PUT here. Managed via the console / internal
        // API instead (GET ?replication still works).
        if queryNames.contains("replication") {
            _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)
            throw S3Error(
                status: .notImplemented, code: "NotImplemented",
                message:
                    "Configuring bucket replication via the S3 API is not supported. Manage replication through the Alarik console or internal API.",
                requestId: req.id)
        }

        if Validator.bucketName.validate(bucketName).isFailure {
            throw S3Error(
                status: .badRequest,
                code: "InvalidBucketName",
                message: "The specified bucket is not valid.", requestId: req.id
            )
        }

        // Authenticate BEFORE the existence check - answering 409 to unsigned requests
        // would let anyone enumerate bucket names without credentials
        let key = try await S3Service.parseAndAuthenticateWithDB(req: req)

        if let existing = try await Bucket.find(app: req.application, name: bucketName) {
            if existing.userId == key.userId {
                // S3 only no-ops re-creating your own bucket as a 200 OK in us-east-1,
                // for legacy compatibility - every other region returns 409
                // BucketAlreadyOwnedByYou instead (verified against the CreateBucket API
                // reference).
                guard AlarikRegion.resolve() == AlarikRegion.default else {
                    throw S3Error(
                        status: .conflict,
                        code: "BucketAlreadyOwnedByYou",
                        message: "Your previous request to create the named bucket succeeded and you already own it."
                    )
                }
                let response = S3Service.buildStandardResponse(status: .ok, requestId: req.id)
                response.headers.replaceOrAdd(name: "Location", value: "/\(bucketName)")
                return response
            }
            throw S3Error(
                status: .conflict,
                code: "BucketAlreadyExists",
                message: "The requested bucket name is not available."
            )
        }

        // `x-amz-bucket-object-lock-enabled: true` creates the bucket with Object Lock on, which
        // turns versioning on with it (verified against the CreateBucket API reference).
        let objectLockEnabled =
            req.headers.first(name: "x-amz-bucket-object-lock-enabled")?.lowercased() == "true"
        try await BucketService.create(
            app: req.application, bucketName: bucketName, userId: key.userId,
            objectLockEnabled: objectLockEnabled)

        let response = S3Service.buildStandardResponse(status: .ok, requestId: req.id)
        response.headers.replaceOrAdd(name: "Location", value: "/\(bucketName)")
        return response
    }

    /// Handles PUT /:bucketName?versioning - set bucket versioning configuration. S3's
    /// `VersioningConfiguration.Status` schema only ever accepts `Enabled` or `Suspended` -
    /// there is no way to PUT your way back to `Disabled` (verified against the
    /// PutBucketVersioning API reference); `Disabled` only ever describes a bucket that has
    /// never had this operation called on it. Any other value, including a well-formed but
    /// unrecognized one, is the same `MalformedXML` 400 S3 returns.
    @Sendable
    private func handleVersioningPut(req: Request, bucketName: String) async throws -> Response {
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)

        let bucket = try await fetchBucket(req: req, bucketName: bucketName)

        let bodyString = try await S3Service.collectBodyString(req: req)

        let newStatus: VersioningStatus
        if bodyString.contains("<Status>Enabled</Status>") {
            newStatus = .enabled
        } else if bodyString.contains("<Status>Suspended</Status>") {
            newStatus = .suspended
        } else {
            throw S3Error(
                status: .badRequest, code: "MalformedXML",
                message:
                    "The XML you provided was not well-formed or did not validate against our published schema.",
                requestId: req.id)
        }

        // Object Lock protects versions, and a suspended bucket overwrites its "null" version
        // in place - so versioning stays on for as long as the lock does, which is for good
        // (verified against the Object Lock user guide).
        if newStatus == .suspended, bucket.objectLock != nil {
            throw S3Error(
                status: .conflict, code: "InvalidBucketState",
                message:
                    "An Object Lock configuration is present on this bucket, so the versioning state cannot be changed.",
                requestId: req.id)
        }

        bucket.versioningStatus = newStatus.rawValue
        try await bucket.save(app: req.application)

        await BucketVersioningCache.shared.setStatus(for: bucketName, status: newStatus)
        CacheInvalidationService.notify(app: req.application, cache: "bucketVersioning", op: .upsert, key: bucketName)

        return S3Service.buildStandardResponse(status: .ok, requestId: req.id)
    }

    /// Handles PUT /:bucketName?policy - set the bucket policy. Only the bucket owner can set
    /// their own bucket's policy, so this always requires strict authentication, never policy.
    @Sendable
    private func handleBucketPolicyPut(req: Request, bucketName: String) async throws -> Response {
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)

        let bucket = try await fetchBucket(req: req, bucketName: bucketName)

        // BlockPublicPolicy rejects PutBucketPolicy outright - every policy this system can
        // store grants Principal "*" access (see BucketPolicy.parseAndValidate), so there's no
        // policy content to inspect; any policy at all is a public-access grant.
        if await BucketPolicyCache.shared.publicAccessBlock(for: bucketName)?.blockPublicPolicy
            == true
        {
            throw S3Error(
                status: .forbidden, code: "AccessDenied",
                message:
                    "Bucket policies cannot be set while BlockPublicPolicy is enabled in this bucket's Public Access Block configuration.",
                requestId: req.id)
        }

        let rawJSON = try await S3Service.collectBodyString(req: req)

        let policy = try BucketPolicy.parseAndValidate(
            rawJSON: rawJSON, bucketName: bucketName, requestId: req.id)

        bucket.policy = rawJSON
        try await bucket.save(app: req.application)

        await BucketPolicyCache.shared.setPolicy(for: bucketName, policy: policy)
        CacheInvalidationService.notify(app: req.application, cache: "bucketPolicy", op: .upsert, key: bucketName)

        return S3Service.buildStandardResponse(status: .noContent, requestId: req.id)
    }

    /// Handles PUT /:bucketName?publicAccessBlock - set the bucket's Public Access Block
    /// configuration.
    @Sendable
    private func handlePublicAccessBlockPut(req: Request, bucketName: String) async throws
        -> Response
    {
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)

        let bucket = try await fetchBucket(req: req, bucketName: bucketName)

        let xml = try await S3Service.collectBodyString(req: req)
        let configuration = PublicAccessBlockConfiguration.parse(xml: xml)

        bucket.blockPublicAcls = configuration.blockPublicAcls
        bucket.ignorePublicAcls = configuration.ignorePublicAcls
        bucket.blockPublicPolicy = configuration.blockPublicPolicy
        bucket.restrictPublicBuckets = configuration.restrictPublicBuckets
        try await bucket.save(app: req.application)

        await BucketPolicyCache.shared.setPublicAccessBlock(
            for: bucketName, configuration: configuration)
        CacheInvalidationService.notify(
            app: req.application, cache: "bucketPublicAccessBlock", op: .upsert, key: bucketName)

        return S3Service.buildStandardResponse(status: .ok, requestId: req.id)
    }

    /// Handles DELETE /:bucketName?publicAccessBlock - removes the bucket's Public Access Block
    /// configuration (resetting all 4 flags to false). S3 returns 204 No Content.
    @Sendable
    private func handlePublicAccessBlockDelete(req: Request, bucketName: String) async throws
        -> HTTPStatus
    {
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)

        let bucket = try await fetchBucket(req: req, bucketName: bucketName)

        bucket.blockPublicAcls = false
        bucket.ignorePublicAcls = false
        bucket.blockPublicPolicy = false
        bucket.restrictPublicBuckets = false
        try await bucket.save(app: req.application)

        await BucketPolicyCache.shared.removePublicAccessBlock(for: bucketName)
        CacheInvalidationService.notify(
            app: req.application, cache: "bucketPublicAccessBlock", op: .remove, key: bucketName)

        return .noContent
    }

    /// Handles PUT /:bucketName?tagging - sets the bucket's tag-set, overwriting any existing
    /// tags entirely (S3 does not merge - verified against the PutBucketTagging API
    /// reference). S3 returns 204 No Content.
    @Sendable
    private func handleBucketTaggingPut(req: Request, bucketName: String) async throws
        -> Response
    {
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)

        let bucket = try await fetchBucket(req: req, bucketName: bucketName)

        let xml = try await S3Service.collectBodyString(req: req)
        let tagging = try Tagging.parse(xml: xml, requestId: req.id)

        bucket.tags = tagging.tags
        try await bucket.save(app: req.application)

        return S3Service.buildStandardResponse(status: .noContent, requestId: req.id)
    }

    /// Handles DELETE /:bucketName?tagging - removes all of the bucket's tags. S3 returns
    /// 204 No Content.
    @Sendable
    private func handleBucketTaggingDelete(req: Request, bucketName: String) async throws
        -> HTTPStatus
    {
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)

        let bucket = try await fetchBucket(req: req, bucketName: bucketName)

        bucket.tags = nil
        try await bucket.save(app: req.application)

        return .noContent
    }

    /// Handles PUT /:bucketName?lifecycle - sets the bucket's lifecycle configuration,
    /// overwriting any existing configuration entirely. S3 returns 200 OK with an empty
    /// body (verified against the PutBucketLifecycleConfiguration API reference).
    @Sendable
    private func handleLifecyclePut(req: Request, bucketName: String) async throws -> Response {
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)

        let bucket = try await fetchBucket(req: req, bucketName: bucketName)

        let xml = try await S3Service.collectBodyString(req: req)
        let configuration = try LifecycleConfiguration.parse(xml: xml, requestId: req.id)

        bucket.lifecycleRules = configuration.rules
        try await bucket.save(app: req.application)

        return S3Service.buildStandardResponse(status: .ok, requestId: req.id)
    }

    /// Handles DELETE /:bucketName?lifecycle - removes the bucket's lifecycle configuration.
    /// S3 returns 204 No Content.
    @Sendable
    private func handleLifecycleDelete(req: Request, bucketName: String) async throws
        -> HTTPStatus
    {
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)

        let bucket = try await fetchBucket(req: req, bucketName: bucketName)

        bucket.lifecycleRules = nil
        try await bucket.save(app: req.application)

        return .noContent
    }

    /// Handles PUT /:bucketName?cors - replaces the bucket's CORS configuration. S3 returns
    /// 200 OK with an empty body (verified against the PutBucketCors API reference).
    @Sendable
    private func handleCORSPut(req: Request, bucketName: String) async throws -> Response {
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)

        let bucket = try await fetchBucket(req: req, bucketName: bucketName)

        let xml = try await S3Service.collectBodyString(req: req)
        let configuration = try CORSConfiguration.parse(xml: xml, requestId: req.id)

        try await Self.storeCORS(configuration.rules, on: bucket, req: req)

        return S3Service.buildStandardResponse(status: .ok, requestId: req.id)
    }

    /// Handles DELETE /:bucketName?cors - removes the bucket's CORS configuration (204).
    @Sendable
    private func handleCORSDelete(req: Request, bucketName: String) async throws -> HTTPStatus {
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)

        let bucket = try await fetchBucket(req: req, bucketName: bucketName)

        try await Self.storeCORS(nil, on: bucket, req: req)

        return .noContent
    }

    /// Saves the rules and brings every node's `BucketCORSCache` up to date - shared with the
    /// console endpoint so the two write paths can never diverge.
    static func storeCORS(_ rules: [CORSRule]?, on bucket: Bucket, req: Request) async throws {
        bucket.corsRules = rules
        try await bucket.save(app: req.application)

        await BucketCORSCache.shared.setConfig(
            for: bucket.name, config: CORSConfiguration(rules: rules ?? []))
        CacheInvalidationService.notify(
            app: req.application, cache: "bucketCORS", op: .upsert, key: bucket.name)
    }

    /// Handles DELETE /:bucketName?replication - clears the bucket's whole replication
    /// configuration (targets and rules). Unlike PUT ?replication, this needs no target
    /// credentials, so - matching S3's DeleteBucketReplication - it's fully supported, not
    /// a 501.
    @Sendable
    private func handleReplicationDelete(req: Request, bucketName: String) async throws
        -> HTTPStatus
    {
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)

        let bucket = try await fetchBucket(req: req, bucketName: bucketName)

        bucket.replicationConfig = nil
        try await bucket.save(app: req.application)

        await ReplicationConfigCache.shared.removeBucket(bucketName)
        CacheInvalidationService.notify(app: req.application, cache: "replicationConfig", op: .remove, key: bucketName)

        return .noContent
    }

    // DELETE /:bucketName
    @Sendable
    func handleBucketDelete(req: Request) async throws -> HTTPStatus {
        let bucketName = try S3Service.extractBucketName(from: req)
        let query = req.url.query ?? ""
        let queryNames = S3Service.queryParameterNames(from: query)

        // Handle DELETE ?publicAccessBlock
        if queryNames.contains("publicaccessblock") {
            return try await handlePublicAccessBlockDelete(req: req, bucketName: bucketName)
        }

        // Handle DELETE ?tagging
        if queryNames.contains("tagging") {
            return try await handleBucketTaggingDelete(req: req, bucketName: bucketName)
        }

        // Handle DELETE ?lifecycle
        if queryNames.contains("lifecycle") {
            return try await handleLifecycleDelete(req: req, bucketName: bucketName)
        }

        // Handle DELETE ?cors
        if queryNames.contains("cors") {
            return try await handleCORSDelete(req: req, bucketName: bucketName)
        }

        // Handle DELETE ?policy
        if queryNames.contains("policy") {
            return try await handleBucketPolicyDelete(req: req, bucketName: bucketName)
        }

        // Handle DELETE ?replication
        if queryNames.contains("replication") {
            return try await handleReplicationDelete(req: req, bucketName: bucketName)
        }

        guard let bucket = try await Bucket.find(app: req.application, name: bucketName) else {
            throw S3Error(
                status: .notFound,
                code: "NoSuchBucket",
                message: "The specified bucket does not exist."
            )
        }

        let key = try await S3Service.parseAndAuthenticateWithDB(req: req)

        if bucket.userId != key.userId {
            throw S3Error(status: .forbidden, code: "AccessDenied", message: "Access Denied")
        }

        let notEmpty: Bool
        do {
            notEmpty = try await ClusterListingService.hasBucketObjects(
                req: req, bucketName: bucketName)
        } catch {
            throw S3Error(
                status: .serviceUnavailable,
                code: "ServiceUnavailable",
                message:
                    "Could not verify the bucket is empty across every cluster node; refusing to delete."
            )
        }
        if notEmpty {
            throw S3Error(
                status: .conflict,
                code: "BucketNotEmpty",
                message: "The bucket you tried to delete is not empty."
            )
        }

        // force: true - the cluster-wide emptiness check above already ran authoritatively, so
        // BucketHandler.delete's own redundant *local-only* re-check is skipped rather than left
        // in as a second, incomplete gate.
        try await BucketService.delete(
            req: req, bucketName: bucketName, userId: bucket.userId, force: true)

        return .noContent
    }

    /// Handles DELETE /:bucketName?policy - removes the bucket policy. Always requires strict
    /// authentication, just like setting it.
    @Sendable
    private func handleBucketPolicyDelete(req: Request, bucketName: String) async throws
        -> HTTPStatus
    {
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)

        let bucket = try await fetchBucket(req: req, bucketName: bucketName)

        bucket.policy = nil
        try await bucket.save(app: req.application)

        await BucketPolicyCache.shared.removePolicy(for: bucketName)
        CacheInvalidationService.notify(app: req.application, cache: "bucketPolicy", op: .remove, key: bucketName)

        return .noContent
    }

    // PUT /:bucketName/*key
    @Sendable
    func handleObjectPut(req: Request) async throws -> Response {
        // Every early-throw path below (routing/admission-control rejection, auth failure, a
        // conditional-header precondition failure) can fire before the body is ever read - see
        // `StreamingBodySpooler.withGuaranteedBodyDrain`'s doc comment for why that would
        // otherwise crash the process.
        try await StreamingBodySpooler.withGuaranteedBodyDrain(req: req) {
        let bucketName = try S3Service.extractBucketName(from: req)
        let keyPath = try S3Service.extractObjectKey(from: req)

        guard !keyPath.isEmpty else {
            throw S3Error(
                status: .badRequest, code: "InvalidArgument",
                message: "Invalid argument", requestId: req.id)
        }

        // NoSuchBucket before AccessDenied, as on S3 and as GET/HEAD already do here - the
        // ownership map answered "no bucket" with a 403, which sent clients chasing credentials.
        try await S3Service.verifyBucketExists(
            bucketName, app: req.application, requestId: req.id)

        let authInfo = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)

        // Computed once and reused for both the routing decision below and the dispatch check
        // further down, so the two can never disagree on whether `partNumber` actually parses -
        // a non-numeric `partNumber` must return InvalidArgument, never silently fall through to
        // a plain-PUT overwrite of the destination object.
        let partNumberStr = req.query[String.self, at: "partNumber"]
        let uploadIdParam = req.query[String.self, at: "uploadId"]
        let isUploadPart = partNumberStr != nil && uploadIdParam != nil
        let queryNames = S3Service.queryParameterNames(from: req.url.query ?? "")
        let hasTaggingParam = queryNames.contains("tagging")
        // PUT ?retention / ?legal-hold change the lock of an existing version in place. They
        // run on the key's primary only: one node deciding every change under its key lock is
        // what makes "may this retention be shortened" a check against the latest state rather
        // than against whichever replica the request happened to land on.
        let isRetentionPut = queryNames.contains("retention")
        let isLegalHoldPut = queryNames.contains("legal-hold")
        let isLockPut = !isUploadPart && (isRetentionPut || isLegalHoldPut)

        // A plain, single-shot PUT or CopyObject destination (no upload-part/tagging) is
        // erasure-coded end to end - routed independently of the rest of this handler's dispatch
        // tree, straight to rank-0 (`erasureCodedRoutingDecision`'s own pinning), never through
        // the top-3 `routeForWrite` path the other branches below still use. UploadPart/tagging
        // PUT remain on plain 3x replication for now (multipart's own EC integration is
        // separate, larger work).
        let usesECDestinationRouting = !isUploadPart && !hasTaggingParam && !isLockPut

        // UploadPart/UploadPartCopy must pin to the exact node coordinating this upload's
        // Create, not "any responsible node" - see multipartRoutingDecision's doc comment.
        // Cluster routing: one check covers this whole handler's dispatch tree (UploadPart,
        // UploadPartCopy, tagging PUT, CopyObject, plain PUT) - all key off this same
        // (bucketName, keyPath).
        let peers: [ClusterNodeInfo]
        var ecWriteFanOut: (peers: [ClusterNodeInfo], config: ClusterErasureCodingConfig)?
        if usesECDestinationRouting {
            switch try await Self.routeSingleObjectWrite(req: req, bucketName: bucketName, key: keyPath) {
            case .local(let localPeers, let fanOut):
                peers = localPeers
                ecWriteFanOut = fanOut
            case .forwarded(let response):
                return response
            }
        } else {
            switch try await ObjectRoutingService.routeForWrite(
                req: req, bucketName: bucketName, key: keyPath,
                requirePrimary: isUploadPart || isLockPut)
            {
            case .local(let localPeers):
                peers = localPeers
            case .forwarded(let response):
                return response
            }
        }

        // Check if this is an UploadPart request (PUT with partNumber & uploadId)
        if isUploadPart {
            guard let partNumberStr, let partNumber = Int(partNumberStr) else {
                throw S3Error(
                    status: .badRequest, code: "InvalidArgument",
                    message: "Part number must be a valid integer.", requestId: req.id)
            }
            let uploadId = uploadIdParam!

            // UploadPartCopy - same query params, but copies the part from another object
            if let copySource = try S3Service.parseCopySource(from: req) {
                return try await handleUploadPartCopy(
                    req: req,
                    destinationBucket: bucketName,
                    uploadId: uploadId,
                    partNumber: partNumber,
                    copySource: copySource
                )
            }

            return try await handleUploadPart(
                req: req,
                bucketName: bucketName,
                key: keyPath,
                uploadId: uploadId,
                partNumber: partNumber,
                authInfo: authInfo
            )
        }

        if isLockPut {
            return isRetentionPut
                ? try await handleObjectRetentionPut(
                    req: req, bucketName: bucketName, key: keyPath, peers: peers)
                : try await handleObjectLegalHoldPut(
                    req: req, bucketName: bucketName, key: keyPath, peers: peers)
        }

        // PUT ?tagging - set the tag-set of an existing object/version, distinct from a plain
        // body PUT
        if hasTaggingParam {
            return try await handleObjectTaggingPut(
                req: req, bucketName: bucketName, key: keyPath, peers: peers)
        }

        let versioningStatus = await BucketVersioningCache.shared.resolvedStatus(app: req.application, bucket: bucketName)

        // Check if this is a copy operation
        if let copySource = try S3Service.parseCopySource(from: req) {
            return try await handleCopyObject(
                req: req,
                destinationBucket: bucketName,
                destinationKey: keyPath,
                copySource: copySource,
                versioningStatus: versioningStatus,
                peers: peers,
                ecWriteFanOut: ecWriteFanOut
            )
        }

        // Conditional writes (If-Match/If-None-Match) - only worth the extra disk lookup when
        // either header is actually present, so plain unconditional PUTs (the overwhelming
        // majority) pay zero extra cost. Checked before collecting the body so a request that's
        // going to be rejected doesn't pay for reading/decoding the upload first.
        if req.headers.first(name: "If-Match") != nil
            || req.headers.first(name: "If-None-Match") != nil
        {
            // Either format: an erasure-coded current object lives in shards, which the plain
            // `.obj` lookup cannot see - it would have let `If-None-Match: *` overwrite it.
            let existing: ObjectMeta? = try await S3Service.offloadBlockingIO(req) {
                let currentVersionId =
                    ObjectFileHandler.isVersioned(bucketName: bucketName, key: keyPath)
                    ? try ObjectFileHandler.getLatestVersionId(bucketName: bucketName, key: keyPath)
                    : nil
                if let shardPath = Self.localHeldShardPath(
                    req: req, bucketName: bucketName, key: keyPath, versionId: currentVersionId)
                {
                    let meta = try ErasureCodedShardReader(path: shardPath).header.objectMeta
                    return meta.isDeleteMarker ? nil : meta
                }
                return try ObjectFileHandler.readCurrentObject(
                    bucketName: bucketName, key: keyPath, loadData: false)?.meta
            }
            try S3Service.validateConditionalPutHeaders(req: req, existingMeta: existing)
        }

        // Object Lock headers and the bucket's default retention, settled before the body is
        // read so a request that cannot be honoured is refused without paying for the upload.
        let newVersionLock = try await ObjectLockService.newVersionLock(
            req: req, bucketName: bucketName, requiresChecksum: true)

        // Stream the body to a spool file with bounded memory - never buffered whole. The
        // spooler decodes aws-chunked framing (verifying every chunk signature), computes
        // MD5/SHA256 incrementally, and enforces the declared x-amz-content-sha256. S3 allows
        // zero-byte objects; a missing body spools to an empty file.
        let spooled = try await StreamingBodySpooler.spool(req: req, authInfo: authInfo)
        defer { spooled.cleanup() }

        // Validate Content-MD5 if provided
        try S3Service.validateContentMD5(req: req, spooled: spooled)

        let etag = spooled.md5Hex
        var meta = ObjectMeta(
            bucketName: bucketName,
            key: keyPath,
            size: spooled.size,
            contentType: req.headers.contentType?.description ?? "application/octet-stream",
            etag: etag,
            updatedAt: Date()
        )

        for (name, value) in req.headers {
            if name.lowercased().hasPrefix("x-amz-meta-") {
                let metaKey = String(name.dropFirst("x-amz-meta-".count)).lowercased()
                meta.metadata[metaKey] = value
            }
        }
        meta.httpHeaders = S3Service.storedObjectHeaders(from: req.headers)
        if S3Service.isReplicationWrite(req) { meta.replicationStatus = S3Service.replicaStatus }
        meta.lock = newVersionLock.state(createdAt: meta.updatedAt)

        // x-amz-tagging sets tags inline at upload time - URL query-string encoded (verified
        // against the PutObject API reference)
        if let taggingHeader = req.headers.first(name: "x-amz-tagging") {
            let tagging = Tagging.parseHeaderValue(taggingHeader)
            guard tagging.tags.count <= Tagging.maxTagCount else {
                throw S3Error(
                    status: .badRequest, code: "InvalidTag",
                    message: "Object tags cannot be greater than \(Tagging.maxTagCount).",
                    requestId: req.id)
            }
            meta.tags = tagging.tags
        }

        // A single-part PUT's checksum is a full-object checksum over the whole body (validated by
        // the spooler from the aws-chunked trailer or an x-amz-checksum-* header).
        meta.checksum = spooled.checksum

        var headers = HTTPHeaders()
        headers.add(name: "ETag", value: S3Service.quoteETag(etag))
        S3Service.addChecksumHeaders(spooled.checksum, to: &headers)

        let writtenVersionId: String?
        if let ecWriteFanOut {
            // Erasure-coded write: mint the version id the same way the plain versioned-write
            // path does (tags/listing behave identically either way), but encode+place shards
            // instead of writing a single `.obj` file.
            let metaToWrite = meta
            let (versionId, versionedMeta, priorLatestVersionId) = try await S3Service.offloadBlockingIO(req) {
                try Self.prepareErasureCodedVersionedWrite(
                    metadata: metaToWrite, bucketName: bucketName, key: keyPath,
                    versioningStatus: versioningStatus)
            }

            let payloadSources: [(path: String, offset: Int, size: Int)]
            var ecTempSourcePath: String?
            switch spooled.storage {
            case .memory(let data):
                let tempPath = Constants.spoolDirectory + ".ec-source-" + UUID().uuidString
                try await S3Service.offloadBlockingIO(req) {
                    try FileManager.default.createDirectory(
                        atPath: Constants.spoolDirectory, withIntermediateDirectories: true)
                    try data.write(to: URL(fileURLWithPath: tempPath))
                }
                ecTempSourcePath = tempPath
                payloadSources = [(path: tempPath, offset: 0, size: data.count)]
            case .file(let spoolPath):
                payloadSources = [(path: spoolPath, offset: 0, size: spooled.size)]
            }
            defer {
                if let ecTempSourcePath { _ = POSIXFile.unlink(ecTempSourcePath) }
            }

            do {
                try await ErasureCodedWriteCoordinator.write(
                    app: req.application, bucketName: bucketName, key: keyPath,
                    objectMeta: versionedMeta, payloadSources: payloadSources,
                    peers: ecWriteFanOut.peers,
                    ecConfig: (ecWriteFanOut.config.dataShards, ecWriteFanOut.config.parityShards),
                    priorLatestVersionId: priorLatestVersionId)
            } catch let error as ErasureCodedCoordinatorError {
                throw S3Error(
                    status: .serviceUnavailable, code: "ServiceUnavailable",
                    message: "\(error)", requestId: req.id)
            }

            if let versionId {
                try await S3Service.offloadBlockingIO(req) {
                    try ObjectFileHandler.updateLatestPointer(
                        bucketName: bucketName, key: keyPath, versionId: versionId)
                }
            }
            writtenVersionId = versionId
        } else {
            // Write with versioning support. Small bodies arrive in memory and take the direct
            // write; large ones were spooled to disk and are copied into the final .obj in fixed
            // windows. Both are fsynced by AtomicObjectWriter before the PUT is acknowledged -
            // real blocking syscalls, so the whole write+fsync+rename sequence is offloaded to
            // the blocking-IO thread pool rather than tying up the async executor.
            let storage = spooled.storage
            let finalMeta = meta
            writtenVersionId = try await S3Service.offloadBlockingIO(req) {
                switch storage {
                case .memory(let data):
                    if versioningStatus != .disabled {
                        return try ObjectFileHandler.writeVersioned(
                            metadata: finalMeta,
                            data: data,
                            bucketName: bucketName,
                            key: keyPath,
                            versioningStatus: versioningStatus
                        )
                    } else {
                        let path = ObjectFileHandler.storagePath(for: bucketName, key: keyPath)
                        try ObjectFileHandler.write(metadata: finalMeta, data: data, to: path)
                        return nil
                    }
                case .file(let spoolPath):
                    let spoolSource = [(path: spoolPath, offset: 0, size: spooled.size)]
                    if versioningStatus != .disabled {
                        return try ObjectFileHandler.writeVersionedStreamed(
                            metadata: finalMeta,
                            payloadSources: spoolSource,
                            bucketName: bucketName,
                            key: keyPath,
                            versioningStatus: versioningStatus
                        )
                    } else {
                        let path = ObjectFileHandler.storagePath(for: bucketName, key: keyPath)
                        try ObjectFileHandler.writeStreamed(
                            metadata: finalMeta, payloadSources: spoolSource, to: path)
                        return nil
                    }
                }
            }
        }
        if let writtenVersionId {
            headers.add(name: "x-amz-version-id", value: writtenVersionId)
        }

        await NotificationService.emit(
            event: .objectCreatedPut, bucketName: bucketName, key: keyPath,
            size: spooled.size, etag: etag, versionId: writtenVersionId,
            requestId: req.id, sourceIP: req.remoteAddress?.ipAddress, app: req.application)
        if !S3Service.isReplicationWrite(req) {
            await ReplicationService.enqueuePut(
                app: req.application, bucketName: bucketName, key: keyPath,
                versionId: writtenVersionId)
        }
        if ecWriteFanOut == nil {
            await ClusterReplicationService.replicateWrite(
                app: req.application, bucketName: bucketName, key: keyPath,
                versionId: writtenVersionId, operation: .put, peers: peers)
        }

        return Response(status: .ok, headers: headers)
        }
    }

    /// Like `ObjectFileHandler.prepareVersionedWrite`, but correct for EC path selection: leaves
    /// `versionId` as true Swift `nil` for `.disabled` buckets instead of the `"null"`-string
    /// sentinel, since EC shard path selection keys off `versionId == nil`. `.suspended` is
    /// unaffected - it genuinely uses versioned storage under the literal name `"null"`.
    static func prepareErasureCodedVersionedWrite(
        metadata: ObjectMeta, bucketName: String, key: String, versioningStatus: VersioningStatus
    ) throws -> (versionId: String?, versionedMeta: ObjectMeta, priorLatestVersionId: String?) {
        guard versioningStatus != .disabled else {
            return (nil, metadata, nil)
        }
        // Capture the version `.latest` points at BEFORE the write, so a failed-quorum rollback
        // can restore it (see ErasureCodedWriteCoordinator.rollback).
        let priorLatestVersionId = try? ObjectFileHandler.getLatestVersionId(
            bucketName: bucketName, key: key)
        let (versionId, _, versionedMeta) = try ObjectFileHandler.prepareVersionedWrite(
            metadata: metadata, bucketName: bucketName, key: key, versioningStatus: versioningStatus)
        return (versionId, versionedMeta, priorLatestVersionId)
    }

    /// Shared in-place metadata rewrite for tagging PUT/DELETE and the admin console's metadata
    /// editor (`InternalObjectController.setObjectMetadata`): EC-aware first (checked directly
    /// against local disk, like GET/DELETE's own EC detection), falling through to the plain
    /// `.obj` `ObjectFileHandler.rewriteMetadata` + best-effort peer push unchanged when the
    /// target isn't erasure-coded. `static`, not instance-private - `S3Controller` has no stored
    /// state, so this is safely callable from other controllers too.
    ///
    /// `transform` may throw to refuse the change, in which case nothing is written anywhere.
    /// `requireQuorum` is for changes that must not be lost (Object Lock): an erasure-coded
    /// version then needs a write quorum of its shards to take the change, else 503 - a plain
    /// one is already covered by `replicateWrite`'s own quorum wait and outbox.
    static func rewriteObjectMetadata(
        req: Request, bucketName: String, key: String, versionId: String?,
        peers: [ClusterNodeInfo], requireQuorum: Bool = false,
        transform: @escaping @Sendable (inout ObjectMeta) throws -> Void
    ) async throws -> ObjectMeta {
        // Shards of a versioned object live under its version id, so "the current version"
        // has to be resolved to one before looking for them - asking with nil would miss the
        // shards and fall through to a plain file that does not exist.
        let (holdsLocalShard, shardVersionId) = try await S3Service.offloadBlockingIO(req) {
            let shardVersionId =
                versionId
                ?? (ObjectFileHandler.isVersioned(bucketName: bucketName, key: key)
                    ? try? ObjectFileHandler.getLatestVersionId(bucketName: bucketName, key: key)
                    : nil)
            let holds = ErasureCodedObjectHandler.holdsAnyLocalShard(
                bucketName: bucketName, key: key, versionId: shardVersionId)
            return (holds, shardVersionId)
        }
        if holdsLocalShard,
            let placement = await ErasureCodedDeleteCoordinator.ecPlacement(
                app: req.application, bucketName: bucketName, key: key),
            placement.responsible.contains(where: { $0.id == placement.selfNodeId })
        {
            do {
                return try await ErasureCodedWriteCoordinator.rewriteMetadata(
                    app: req.application, bucketName: bucketName, key: key,
                    versionId: shardVersionId, responsible: placement.responsible,
                    selfNodeId: placement.selfNodeId, requireQuorum: requireQuorum,
                    transform: transform)
            } catch let error as ErasureCodedCoordinatorError {
                throw S3Error(
                    status: .serviceUnavailable, code: "ServiceUnavailable",
                    message: "\(error)", requestId: req.id)
            }
        }

        let resolvedPath: String? = try await S3Service.offloadBlockingIO(req) {
            if let path = try ObjectFileHandler.resolvePath(
                bucketName: bucketName, key: key, versionId: versionId)
            {
                return path
            }
            // The "null" version of a key written before versioning was enabled lives at the
            // plain path (the same fallback GET and deleteVersion have).
            let plainPath = ObjectFileHandler.storagePath(for: bucketName, key: key)
            if versionId == "null",
                ObjectFileHandler.keyExists(for: bucketName, key: key, path: plainPath)
            {
                return plainPath
            }
            return nil
        }
        guard let path = resolvedPath else {
            throw S3Error(
                status: .notFound, code: "NoSuchKey",
                message: "The specified key does not exist.", requestId: req.id)
        }

        // Metadata-only rewrite - the payload is window-copied from the file to itself, never
        // buffered, so this doesn't cost a full read+rewrite of a potentially huge object.
        let updatedMeta = try await S3Service.offloadBlockingIO(req) {
            try ObjectFileHandler.rewriteMetadata(
                bucketName: bucketName, key: key, at: path, transform: transform)
        }

        // Cluster peers physically hold the exact same version file, so a change must be pushed
        // to them too - an in-place metadata edit has no outbox task backing it the way an
        // object write/delete does, so without this a peer would silently serve stale metadata
        // forever rather than just temporarily lagging behind.
        await ClusterReplicationService.replicateWrite(
            app: req.application, bucketName: bucketName, key: key,
            versionId: updatedMeta.versionId, operation: .put, peers: peers)

        return updatedMeta
    }

    /// Handles PUT /:bucket/:key?tagging - sets the tag-set of a specific object version (or
    /// the current one if no `versionId` is given). Modifies the existing version's metadata in
    /// place - does not create a new version. S3 returns 200 with x-amz-version-id
    /// (verified against the PutObjectTagging API reference). Auth is already done by the
    /// caller (`handleObjectPut`) before dispatching here.
    @Sendable
    private func handleObjectTaggingPut(
        req: Request, bucketName: String, key: String, peers: [ClusterNodeInfo]
    )
        async throws -> Response
    {
        let versionId = req.query[String.self, at: "versionId"]
        let xml = try await S3Service.collectBodyString(req: req)
        let tagging = try Tagging.parse(xml: xml, requestId: req.id)

        let updatedMeta = try await Self.rewriteObjectMetadata(
            req: req, bucketName: bucketName, key: key, versionId: versionId, peers: peers
        ) { $0.tags = tagging.tags }

        var headers = HTTPHeaders()
        if let versionId = updatedMeta.versionId {
            headers.add(name: "x-amz-version-id", value: versionId)
        }
        return Response(status: .ok, headers: headers)
    }

    /// Handles GET /:bucket/:key?tagging - returns the tag-set of a specific object version (or
    /// the current one). Always 200, even with no tags (verified against the GetObjectTagging
    /// API reference - unlike bucket tagging, which 404s when unset).
    @Sendable
    private func handleObjectTaggingGet(req: Request, bucketName: String, key: String)
        async throws -> Response
    {
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)

        let (isLocal, candidates, responsible) =
            await ObjectRoutingService.erasureCodedReadPlacement(
                req: req, bucketName: bucketName, key: key)
        if !isLocal {
            return try await ClusterForwardingClient.forward(req: req, candidates: candidates)
        }

        let versionId = req.query[String.self, at: "versionId"]
        // See handleObjectHead's identical fallthrough: isLocal only proves membership in the
        // wider top-(k+m) set, not the legacy top-3 a plain (non-EC) object actually replicates
        // to.
        if !(await Self.hasLocalECShard(
            req: req, bucketName: bucketName, key: key, versionId: versionId,
            responsible: responsible)),
            let forwarded = try await forwardIfNeeded(req: req, bucketName: bucketName, key: key)
        {
            return forwarded
        }
        let meta = try await Self.resolveObjectMetaEitherFormat(
            req: req, bucketName: bucketName, key: key, versionId: versionId,
            responsible: responsible)
        // A key whose latest version is a delete marker has no current tag-set - 404, matching
        // GetObject/HeadObject. `resolveObjectMetaEitherFormat` returns the marker's own meta
        // (unlike the plain `resolvePath`, which nils delete markers), so the guard lives here.
        if meta.isDeleteMarker && versionId == nil {
            throw S3Error(
                status: .notFound, code: "NoSuchKey",
                message: "The specified key does not exist.", requestId: req.id)
        }
        let tagging = Tagging(tags: meta.tags ?? [:])

        let response = S3Service.buildXMLResponse(data: Data(tagging.toXML().utf8))
        if let versionId = meta.versionId {
            response.headers.add(name: "x-amz-version-id", value: versionId)
        }
        return response
    }

    /// Handles DELETE /:bucket/:key?tagging - removes all tags from a specific object version
    /// (or the current one). S3 returns 204 No Content. Auth is already done by the
    /// caller (`handleObjectDelete`) before dispatching here.
    @Sendable
    private func handleObjectTaggingDelete(
        req: Request, bucketName: String, key: String, peers: [ClusterNodeInfo]
    )
        async throws -> Response
    {
        let versionId = req.query[String.self, at: "versionId"]

        let updatedMeta = try await Self.rewriteObjectMetadata(
            req: req, bucketName: bucketName, key: key, versionId: versionId, peers: peers
        ) { $0.tags = nil }

        var headers = HTTPHeaders()
        if let versionId = updatedMeta.versionId {
            headers.add(name: "x-amz-version-id", value: versionId)
        }
        return Response(status: .noContent, headers: headers)
    }

    // Helper method to handle copy operations
    @Sendable
    /// Resolves a CopyObject/UploadPartCopy source - locally if this node holds it, otherwise
    /// fetches it from a responsible peer into a local temp file first. Source and destination
    /// of a copy can be arbitrary, unrelated buckets/keys, so the source may live elsewhere even
    /// though this node is correctly responsible for the destination. Callers must call `cleanup`
    /// once done reading (a no-op when the source was local).
    private func resolveCopySource(
        req: Request, bucketName: String, key: String, versionId: String?
    ) async throws -> (
        meta: ObjectMeta, path: String, payloadOffset: Int, payloadSize: Int, cleanup: () -> Void
    ) {
        let (isLocal, candidates, responsible) =
            await ObjectRoutingService.erasureCodedReadPlacement(
                req: req, bucketName: bucketName, key: key)

        // EC-aware: a copy source can be any unrelated bucket/key, so it may be erasure-coded
        // even when the destination isn't (or vice versa) - checked directly against disk
        // (locally, or via one network probe to rank-0), never assumed from the destination's
        // own routing.
        if let clusterConfig = req.application.storage[ClusterConfigurationKey.self],
            req.application.storage[ClusterErasureCodingConfigKey.self] != nil,
            !responsible.isEmpty
        {
            let effectiveVersionId: String?
            if let versionId {
                effectiveVersionId = versionId
            } else if isLocal {
                effectiveVersionId = try await S3Service.offloadBlockingIO(req) {
                    ObjectFileHandler.isVersioned(bucketName: bucketName, key: key)
                        ? try ObjectFileHandler.getLatestVersionId(bucketName: bucketName, key: key)
                        : nil
                }
            } else {
                effectiveVersionId = await ClusterReplicationClient.resolveLatestVersionId(
                    app: req.application, candidates: responsible, bucketName: bucketName, key: key)
            }

            if await isSourceErasureCoded(
                req: req, responsible: responsible, bucketName: bucketName, key: key,
                versionId: effectiveVersionId)
            {
                let (meta, stream) = try await ErasureCodedReadCoordinator.read(
                    app: req.application, bucketName: bucketName, key: key,
                    versionId: effectiveVersionId, responsible: responsible,
                    selfNodeId: clusterConfig.nodeId, requestId: req.id)
                let tempPath = try await Self.drainToTempFile(stream: stream, app: req.application)
                return (meta, tempPath, 0, meta.size, { _ = POSIXFile.unlink(tempPath) })
            }
        }

        // isLocal only proves membership in the wider top-(k+m) set - the EC check above already
        // confirmed this source isn't erasure-coded, so a genuine local read is only valid when
        // this node also holds the legacy top-3 plain replica. Once k+m > 3 a node can be local
        // under the wide check without ever having received this plain object at all.
        if let clusterConfig = req.application.storage[ClusterConfigurationKey.self],
            isLocal,
            !ObjectRoutingService.isLegacyReplica(
                responsible: responsible, selfNodeId: clusterConfig.nodeId)
        {
            let (tempPath, meta) = try await ClusterReplicationClient.fetchObjectToTempFile(
                app: req.application, candidates: Array(responsible.prefix(PlacementService.replicationFactor)),
                bucketName: bucketName, key: key, versionId: versionId, requestId: req.id)
            return (meta, tempPath, 0, meta.size, { _ = POSIXFile.unlink(tempPath) })
        }

        if isLocal {
            let (meta, path, offset, size) = try await S3Service.offloadBlockingIO(req) {
                try S3Service.resolveObjectForCopy(
                    bucketName: bucketName, key: key, versionId: versionId, requestId: req.id)
            }
            return (meta, path, offset, size, {})
        }
        let (tempPath, meta) = try await ClusterReplicationClient.fetchObjectToTempFile(
            app: req.application, candidates: candidates, bucketName: bucketName, key: key,
            versionId: versionId, requestId: req.id)
        return (meta, tempPath, 0, meta.size, { _ = POSIXFile.unlink(tempPath) })
    }

    /// Single rank-0 probe, matching the plan's "rank-0 always self-describes" design: rank-0
    /// physically holds either the plain `.obj` or shard index 0 for every version, so asking it
    /// alone (locally if it's us, one network call otherwise) is enough to know the format -
    /// no need to probe all `k+m` candidates just to answer "is this EC or not".
    private func isSourceErasureCoded(
        req: Request, responsible: [ClusterNodeInfo], bucketName: String, key: String,
        versionId: String?
    ) async -> Bool {
        guard let rank0 = responsible.first else { return false }
        if let config = req.application.storage[ClusterConfigurationKey.self],
            rank0.id == config.nodeId
        {
            let path =
                versionId != nil
                ? ErasureCodedObjectHandler.versionedShardPath(
                    bucketName: bucketName, key: key, versionId: versionId!, shardIndex: 0)
                : ErasureCodedObjectHandler.shardPath(bucketName: bucketName, key: key, shardIndex: 0)
            return FileManager.default.fileExists(atPath: path)
        }
        return await ClusterReplicationClient.shardExists(
            app: req.application, node: rank0, bucketName: bucketName, key: key,
            versionId: versionId, shardIndex: 0)
    }

    /// Drains an `ErasureCodedReadCoordinator.read` stream into a local temp file - CopyObject's
    /// downstream logic (ETag computation, metadata merge, writing the destination) already
    /// expects a plain `(path, offset, size)` source, the same shape every other copy-source
    /// resolution in this handler produces. Caller must unlink the returned path once done.
    /// `static`, not instance-private - reused by `InternalBucketController`'s console download.
    static func drainToTempFile(
        stream: AsyncThrowingStream<ByteBuffer, any Error>, app: Application
    ) async throws -> String {
        let threadPool = app.threadPool
        let tempPath = Constants.spoolDirectory + ".ec-copy-source-" + UUID().uuidString
        let fd = try await threadPool.runIfActive { () -> Int32 in
            var fd = POSIXFile.openWrite(tempPath, O_WRONLY | O_CREAT | O_TRUNC, 0o644)
            if fd < 0 && errno == ENOENT {
                try FileManager.default.createDirectory(
                    atPath: Constants.spoolDirectory, withIntermediateDirectories: true)
                fd = POSIXFile.openWrite(tempPath, O_WRONLY | O_CREAT | O_TRUNC, 0o644)
            }
            guard fd >= 0 else {
                throw S3Error(
                    status: .internalServerError, code: "InternalError",
                    message: "Failed to open EC copy-source temp file")
            }
            return fd
        }
        do {
            for try await buffer in stream {
                let chunk = buffer
                try await threadPool.runIfActive {
                    try chunk.withUnsafeReadableBytes { raw in
                        try StreamingIOLoops.writeFully(fd: fd, raw)
                    }
                }
            }
            _ = try await threadPool.runIfActive { POSIXFile.close(fd) }
        } catch {
            _ = try? await threadPool.runIfActive { POSIXFile.close(fd) }
            _ = POSIXFile.unlink(tempPath)
            throw error
        }
        return tempPath
    }

    enum SingleObjectWriteRouting {
        case local(
            peers: [ClusterNodeInfo],
            ecWriteFanOut: (peers: [ClusterNodeInfo], config: ClusterErasureCodingConfig)?)
        case forwarded(Response)
    }

    /// Routing for a whole-object write (plain PUT, a CopyObject destination): erasure-coded
    /// and pinned to rank-0 when the cluster is EC-configured, plain replication otherwise.
    /// Shared with the console's copy endpoint so both write paths place objects identically.
    static func routeSingleObjectWrite(req: Request, bucketName: String, key: String)
        async throws -> SingleObjectWriteRouting
    {
        if let ecConfig = req.application.storage[ClusterErasureCodingConfigKey.self] {
            switch try await ObjectRoutingService.routeForErasureCodedWrite(
                req: req, bucketName: bucketName, key: key)
            {
            case .notClustered:
                // Unreachable (ecConfig != nil implies cluster mode is on), but fall through to
                // the plain non-EC write exactly like a genuinely non-clustered node.
                return .local(peers: [], ecWriteFanOut: nil)
            case .local(let peers):
                return .local(peers: [], ecWriteFanOut: (peers, ecConfig))
            case .forwarded(let response):
                return .forwarded(response)
            }
        }
        switch try await ObjectRoutingService.routeForWrite(
            req: req, bucketName: bucketName, key: key, requirePrimary: false)
        {
        case .local(let peers):
            return .local(peers: peers, ecWriteFanOut: nil)
        case .forwarded(let response):
            return .forwarded(response)
        }
    }

    /// What a copy's destination takes besides the bytes. `checksumAlgorithm` nil skips the
    /// extra read a fresh checksum costs.
    struct CopyAttributes {
        var contentType: String
        var userMetadata: [String: String]
        var httpHeaders: [String: String]?
        var tags: [String: String]?
        var checksumAlgorithm: String?

        /// S3's COPY directive: everything carried over from the source unchanged.
        static func carriedOver(from source: ObjectMeta) -> CopyAttributes {
            CopyAttributes(
                contentType: source.contentType, userMetadata: source.metadata,
                httpHeaders: source.httpHeaders, tags: source.tags,
                checksumAlgorithm: source.checksum?.algorithm)
        }
    }

    struct CopyOutcome {
        /// The destination as written, version id included.
        let meta: ObjectMeta
        let sourceVersionId: String?
    }

    /// Copies `copySource` to a destination the caller has already routed to this node, and
    /// emits the event, replication and cluster-replication side effects of any other write.
    /// Source and destination can be unrelated buckets/keys, so the source is resolved to a
    /// local file first (fetched from a peer if need be) and streamed file-to-file in fixed
    /// windows, never buffered whole. `attributes` runs once the source is known; the S3 handler
    /// also does its `x-amz-copy-source-if-*` checks there.
    func copyObject(
        req: Request,
        destinationBucket: String,
        destinationKey: String,
        copySource: CopySource,
        versioningStatus: VersioningStatus,
        peers: [ClusterNodeInfo],
        ecWriteFanOut: (peers: [ClusterNodeInfo], config: ClusterErasureCodingConfig)?,
        attributes: (ObjectMeta) throws -> CopyAttributes
    ) async throws -> CopyOutcome {
        let (sourceMeta, sourcePath, sourcePayloadOffset, sourcePayloadSize, cleanupSource) =
            try await resolveCopySource(
                req: req, bucketName: copySource.bucketName, key: copySource.key,
                versionId: copySource.versionId)
        defer { cleanupSource() }

        // Verified against the CopyObject API reference: a delete marker named by version id is
        // not a copyable object (an implicit latest-is-marker is already NoSuchKey above).
        if sourceMeta.isDeleteMarker {
            throw S3Error(
                status: .badRequest, code: "InvalidRequest",
                message:
                    "The source of a copy request may not specifically refer to a delete marker by version id.",
                requestId: req.id)
        }

        let attributes = try attributes(sourceMeta)

        // The copy is a new version of its own: it takes the lock this request asks for or the
        // destination bucket's default, never the source's (verified against the CopyObject
        // API reference).
        let newVersionLock = try await ObjectLockService.newVersionLock(
            req: req, bucketName: destinationBucket, requiresChecksum: false)

        // The destination's ETag is the plain MD5 of the copied bytes. A single-part source's
        // ETag already is exactly that; a multipart source ("-N" suffix) needs one streaming
        // hash pass over the payload.
        let etag: String
        if sourceMeta.etag.contains("-") {
            etag = try await S3Service.offloadBlockingIO(req) {
                try ObjectFileHandler.md5HexOfFileRegion(
                    path: sourcePath, offset: sourcePayloadOffset, size: sourcePayloadSize)
            }
        } else {
            etag = sourceMeta.etag
        }

        // A copy is a single-object operation, so the destination gets a fresh FULL_OBJECT
        // checksum computed over the copied bytes (S3 recomputes rather than carrying the value
        // over, since a multipart source's stored checksum wouldn't match a single-object
        // destination).
        var destinationChecksum: ObjectChecksum?
        if let checksumAlgorithm = attributes.checksumAlgorithm {
            let value = try await S3Service.offloadBlockingIO(req) {
                try ObjectFileHandler.flexibleChecksumOfFileRegion(
                    path: sourcePath, offset: sourcePayloadOffset, size: sourcePayloadSize,
                    algorithm: checksumAlgorithm)
            }
            destinationChecksum = value.map {
                ObjectChecksum(algorithm: checksumAlgorithm, value: $0, type: .fullObject)
            }
        }

        var destinationMeta = ObjectMeta(
            bucketName: destinationBucket,
            key: destinationKey,
            size: sourcePayloadSize,
            contentType: attributes.contentType,
            etag: etag,
            metadata: attributes.userMetadata,
            updatedAt: Date(),
            tags: attributes.tags,
            checksum: destinationChecksum,
            httpHeaders: attributes.httpHeaders
        )
        destinationMeta.lock = newVersionLock.state(createdAt: destinationMeta.updatedAt)

        // Write with versioning support - payload window-copied from the source file. Real
        // blocking file IO (open/read/write/fsync/rename), so it's offloaded rather than
        // tying up the async executor for the whole copy.
        let copySources = [
            (path: sourcePath, offset: sourcePayloadOffset, size: sourcePayloadSize)
        ]
        let writtenMeta = destinationMeta

        let versionId: String?
        if let ecWriteFanOut {
            let (mintedVersionId, versionedMeta, priorLatestVersionId) = try await S3Service.offloadBlockingIO(req) {
                try Self.prepareErasureCodedVersionedWrite(
                    metadata: writtenMeta, bucketName: destinationBucket, key: destinationKey,
                    versioningStatus: versioningStatus)
            }

            do {
                try await ErasureCodedWriteCoordinator.write(
                    app: req.application, bucketName: destinationBucket, key: destinationKey,
                    objectMeta: versionedMeta, payloadSources: copySources,
                    peers: ecWriteFanOut.peers,
                    ecConfig: (ecWriteFanOut.config.dataShards, ecWriteFanOut.config.parityShards),
                    priorLatestVersionId: priorLatestVersionId)
            } catch let error as ErasureCodedCoordinatorError {
                throw S3Error(
                    status: .serviceUnavailable, code: "ServiceUnavailable",
                    message: "\(error)", requestId: req.id)
            }

            if let mintedVersionId {
                try await S3Service.offloadBlockingIO(req) {
                    try ObjectFileHandler.updateLatestPointer(
                        bucketName: destinationBucket, key: destinationKey,
                        versionId: mintedVersionId)
                }
            }
            versionId = mintedVersionId
        } else {
            versionId = try await S3Service.offloadBlockingIO(req) {
                if versioningStatus != .disabled {
                    return try ObjectFileHandler.writeVersionedStreamed(
                        metadata: writtenMeta,
                        payloadSources: copySources,
                        bucketName: destinationBucket,
                        key: destinationKey,
                        versioningStatus: versioningStatus
                    )
                } else {
                    let destinationPath = ObjectFileHandler.storagePath(
                        for: destinationBucket, key: destinationKey)
                    try ObjectFileHandler.writeStreamed(
                        metadata: writtenMeta, payloadSources: copySources, to: destinationPath)
                    return nil
                }
            }
        }
        destinationMeta.versionId = versionId

        await NotificationService.emit(
            event: .objectCreatedCopy, bucketName: destinationBucket, key: destinationKey,
            size: destinationMeta.size, etag: etag, versionId: versionId,
            requestId: req.id, sourceIP: req.remoteAddress?.ipAddress, app: req.application)
        if !S3Service.isReplicationWrite(req) {
            await ReplicationService.enqueuePut(
                app: req.application, bucketName: destinationBucket, key: destinationKey,
                versionId: versionId)
        }
        if ecWriteFanOut == nil {
            await ClusterReplicationService.replicateWrite(
                app: req.application, bucketName: destinationBucket, key: destinationKey,
                versionId: versionId, operation: .put, peers: peers)
        }

        return CopyOutcome(meta: destinationMeta, sourceVersionId: sourceMeta.versionId)
    }

    /// The metadata and tagging directives (verified against the CopyObject API reference):
    /// COPY (the default) carries the source's over wholesale, REPLACE takes them from this
    /// request instead - all-or-nothing per directive, never merged. Standard headers follow
    /// the metadata directive, like Content-Type. The checksum is recomputed in the algorithm
    /// requested here, else the source's.
    private static func copyAttributes(from req: Request, source: ObjectMeta) throws
        -> CopyAttributes
    {
        var attributes = CopyAttributes.carriedOver(from: source)

        if S3Service.shouldReplaceMetadata(req: req) {
            attributes.contentType = req.headers.contentType?.description ?? source.contentType
            attributes.userMetadata = [:]
            for (name, value) in req.headers where name.lowercased().hasPrefix("x-amz-meta-") {
                let metaKey = String(name.dropFirst("x-amz-meta-".count)).lowercased()
                attributes.userMetadata[metaKey] = value
            }
            attributes.httpHeaders = S3Service.storedObjectHeaders(from: req.headers)
        }

        if req.headers.first(name: "x-amz-tagging-directive")?.uppercased() == "REPLACE" {
            let tagging = Tagging.parseHeaderValue(
                req.headers.first(name: "x-amz-tagging") ?? "")
            guard tagging.tags.count <= Tagging.maxTagCount else {
                throw S3Error(
                    status: .badRequest, code: "InvalidTag",
                    message: "Object tags cannot be greater than \(Tagging.maxTagCount).",
                    requestId: req.id)
            }
            attributes.tags = tagging.tags.isEmpty ? nil : tagging.tags
        }

        if let requested = S3Service.requestedChecksumAlgorithm(req) {
            attributes.checksumAlgorithm = requested
        }
        return attributes
    }

    private func handleCopyObject(
        req: Request,
        destinationBucket: String,
        destinationKey: String,
        copySource: CopySource,
        versioningStatus: VersioningStatus,
        peers: [ClusterNodeInfo] = [],
        ecWriteFanOut: (peers: [ClusterNodeInfo], config: ClusterErasureCodingConfig)? = nil
    ) async throws -> Response {
        try await S3Service.verifyBucketExists(
            copySource.bucketName, app: req.application, requestId: req.id)

        // Authenticate access to source bucket
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: copySource.bucketName)

        // Preconditions first, header-only, so a failing `x-amz-copy-source-if-*` never pays for
        // pulling a remote or erasure-coded source. Re-checked below against the bytes actually
        // copied, which also covers a source this node cannot describe without fetching it.
        if req.headers.contains(where: { $0.name.lowercased().hasPrefix("x-amz-copy-source-if-") }) {
            let (_, _, sourceResponsible) = await ObjectRoutingService.erasureCodedReadPlacement(
                req: req, bucketName: copySource.bucketName, key: copySource.key)
            if let headMeta = try? await Self.resolveObjectMetaEitherFormat(
                req: req, bucketName: copySource.bucketName, key: copySource.key,
                versionId: copySource.versionId, responsible: sourceResponsible)
            {
                try S3Service.validateCopyConditions(req: req, sourceMeta: headMeta)
            }
        }

        let outcome = try await copyObject(
            req: req, destinationBucket: destinationBucket, destinationKey: destinationKey,
            copySource: copySource, versioningStatus: versioningStatus, peers: peers,
            ecWriteFanOut: ecWriteFanOut
        ) { sourceMeta in
            try S3Service.validateCopyConditions(req: req, sourceMeta: sourceMeta)
            return try Self.copyAttributes(from: req, source: sourceMeta)
        }

        var headers = HTTPHeaders()
        headers.add(name: .contentType, value: "application/xml")
        S3Service.addChecksumHeaders(outcome.meta.checksum, to: &headers)
        if let versionId = outcome.meta.versionId {
            headers.add(name: "x-amz-version-id", value: versionId)
        }
        if let sourceVersionId = outcome.sourceVersionId {
            headers.add(name: "x-amz-copy-source-version-id", value: sourceVersionId)
        }

        // Build copy result response (S3 returns XML for copy operations)
        var copyChecksumXML = ""
        if let checksum = outcome.meta.checksum {
            let tag = "Checksum\(checksum.algorithm.uppercased())"
            copyChecksumXML = "\n    <\(tag)>\(checksum.value)</\(tag)>"
        }
        let copyResult = """
            <?xml version="1.0" encoding="UTF-8"?>
            <CopyObjectResult>
                <LastModified>\(ISO8601DateFormatter().string(from: outcome.meta.updatedAt))</LastModified>
                <ETag>"\(outcome.meta.etag)"</ETag>\(copyChecksumXML)
            </CopyObjectResult>
            """

        return Response(status: .ok, headers: headers, body: .init(string: copyResult))
    }

    // GET /:bucketName/*key
    @Sendable
    func handleObjectGet(req: Request) async throws -> Response {
        let bucketName = try S3Service.extractBucketName(from: req)
        let keyPath = try S3Service.extractObjectKey(from: req)

        try await S3Service.verifyBucketExists(
            bucketName, app: req.application, requestId: req.id)

        // ListParts (GET with uploadId) always requires strict auth - it isn't in the
        // public-access whitelist, so it's checked before any anonymous-access decision.
        if let uploadId = req.query[String.self, at: "uploadId"] {
            _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)
            if let forwarded = try await forwardIfNeeded(
                req: req, bucketName: bucketName, key: keyPath, requirePrimary: true)
            {
                return forwarded
            }
            return try await handleListParts(
                req: req,
                bucketName: bucketName,
                key: keyPath,
                uploadId: uploadId
            )
        }

        // GetObjectAttributes - GET ?attributes, its own permission (strict auth, not in the
        // public whitelist), returns object metadata (ETag/Checksum/ObjectParts/Size/StorageClass).
        if S3Service.queryParameterNames(from: req.url.query ?? "").contains("attributes") {
            return try await handleGetObjectAttributes(
                req: req, bucketName: bucketName, key: keyPath)
        }

        // GetObjectRetention / GetObjectLegalHold - their own permissions, strict auth only.
        let subresources = S3Service.queryParameterNames(from: req.url.query ?? "")
        if subresources.contains("retention") {
            return try await handleObjectRetentionGet(req: req, bucketName: bucketName, key: keyPath)
        }
        if subresources.contains("legal-hold") {
            return try await handleObjectLegalHoldGet(req: req, bucketName: bucketName, key: keyPath)
        }

        // GetObjectTagging - a different permission than GetObject in S3, not covered by
        // the bucket-policy public-access whitelist, so it always requires strict auth. Exact
        // parameter-name match: a plain GetObject with e.g.
        // ?response-content-disposition=...tagging-report.csv must never be misrouted here just
        // because that unrelated parameter's *value* contains the word "tagging".
        if S3Service.queryParameterNames(from: req.url.query ?? "").contains("tagging") {
            return try await handleObjectTaggingGet(req: req, bucketName: bucketName, key: keyPath)
        }

        // Check for versionId query parameter
        let versionId = req.query[String.self, at: "versionId"]

        let authInfo = try await S3Service.authenticateOrAuthorizePublic(
            req: req, bucketName: bucketName,
            action: versionId != nil ? .getObjectVersion : .getObject, key: keyPath)
        // What every successful response gets on its way out: the version's Object Lock
        // headers (owner only), and the `response-*` overrides - signed requests only, as on S3.
        let finish: (Response, ObjectMeta) async -> Response = { response, meta in
            await ObjectLockService.addLockHeaders(
                to: response, meta: meta, req: req, bucketName: bucketName, authInfo: authInfo)
            if authInfo != nil { S3Service.applyResponseHeaderOverrides(req: req, to: response) }
            return response
        }

        // EC-aware locality: any of the wider top-(k+m) responsible nodes can serve a read
        // (no pinning needed, unlike writes) - a strict superset of the plain top-3 check
        // `forwardIfNeeded` does, so this replaces it entirely for this handler rather than
        // running both.
        let (isLocal, candidates, responsible) =
            await ObjectRoutingService.erasureCodedReadPlacement(
                req: req, bucketName: bucketName, key: keyPath)
        if !isLocal {
            return try await ClusterForwardingClient.forward(req: req, candidates: candidates)
        }

        // Resolve the effective version id the same way every version-aware lookup in this
        // codebase does - works identically for EC and plain versions, since both share the
        // same `.latest` pointer / `.versions` directory convention; only the payload format
        // (shards vs a single file) differs.
        let effectiveVersionId: String?
        if let versionId {
            effectiveVersionId = versionId
        } else {
            effectiveVersionId = try await S3Service.offloadBlockingIO(req) {
                ObjectFileHandler.isVersioned(bucketName: bucketName, key: keyPath)
                    ? try ObjectFileHandler.getLatestVersionId(bucketName: bucketName, key: keyPath)
                    : nil
            }
        }

        // Is this an erasure-coded object? Discover it location-independently: this node holds a
        // shard (fast path, no network), or - only when there's no local plain object either, so
        // plain reads never pay for it - a responsible peer holds one (the mid-reindex window
        // where this coordinating node hasn't received its own shard yet). Either way the read is
        // a gather-and-decode across the responsible set; falling through to the plain path is
        // reserved for genuinely plain-replicated objects and true 404s.
        if let clusterConfig = req.application.storage[ClusterConfigurationKey.self],
            req.application.storage[ClusterErasureCodingConfigKey.self] != nil,
            responsible.contains(where: { $0.id == clusterConfig.nodeId })
        {
            let (holdsShard, plainResolvesLocally) = try await S3Service.offloadBlockingIO(req) {
                let holds = !ErasureCodedObjectHandler.locallyHeldShardIndices(
                    bucketName: bucketName, key: keyPath, versionId: effectiveVersionId
                ).isEmpty
                let plain =
                    holds
                    ? false
                    : ((try? ObjectFileHandler.resolvePath(
                        bucketName: bucketName, key: keyPath, versionId: versionId)) ?? nil) != nil
                return (holds, plain)
            }
            var isErasureCoded = holdsShard
            if !isErasureCoded && !plainResolvesLocally {
                isErasureCoded = await Self.anyPeerHoldsShard(
                    req: req, responsible: responsible, selfNodeId: clusterConfig.nodeId,
                    bucketName: bucketName, key: keyPath, versionId: effectiveVersionId)
            }

            if isErasureCoded {
                // Gather + resolve metadata first (no body streamed yet), so the delete-marker
                // 404, conditional-header checks, and Range parsing/validation all happen before
                // committing to decode - and a ranged request only reconstructs the stripes it
                // actually needs.
                let prepared = try await ErasureCodedReadCoordinator.prepare(
                    app: req.application, bucketName: bucketName, key: keyPath,
                    versionId: effectiveVersionId, responsible: responsible,
                    selfNodeId: clusterConfig.nodeId, requestId: req.id)
                let meta = prepared.meta

                if meta.isDeleteMarker && versionId == nil {
                    prepared.discard()
                    throw S3Error(
                        status: .notFound, code: "NoSuchKey",
                        message: "The specified key does not exist.", requestId: req.id)
                }
                let partSelection: (range: ByteRange?, partsCount: Int)?
                let byteRange: ByteRange?
                do {
                    try S3Service.validateConditionalHeaders(req: req, meta: meta)
                    partSelection = try S3Service.partSelection(req: req, meta: meta)
                    if let partSelection {
                        byteRange = partSelection.range
                    } else {
                        byteRange =
                            req.headers.first(name: .range) != nil
                            ? try S3RangeParser.parseRange(from: req, fileSize: meta.size) : nil
                    }
                } catch {
                    prepared.discard()
                    throw error
                }

                let body = ErasureCodedReadCoordinator.streamBody(
                    app: req.application, prepared: prepared,
                    range: byteRange.map { ($0.start, $0.end) })

                let response = S3Service.buildObjectMetadataResponse(
                    meta: meta, includeBody: false, data: nil, range: nil)
                let bodyLength = byteRange?.length ?? meta.size
                response.status = byteRange != nil ? .partialContent : .ok
                response.headers.replaceOrAdd(name: .contentLength, value: String(bodyLength))
                if let byteRange {
                    response.headers.replaceOrAdd(
                        name: "Content-Range", value: byteRange.contentRange(fileSize: meta.size))
                }
                S3Service.addVersionHeaders(to: response, meta: meta)
                if let tagCount = meta.tags?.count, tagCount > 0 {
                    response.headers.add(name: "x-amz-tagging-count", value: String(tagCount))
                }
                if let partSelection {
                    response.headers.replaceOrAdd(
                        name: S3Service.partsCountHeader, value: String(partSelection.partsCount))
                }
                response.body = Response.Body(
                    managedAsyncStream: { writer in
                        for try await chunk in body {
                            try await writer.writeBuffer(chunk)
                        }
                    }, count: bodyLength)
                return await finish(response, meta)
            }
        }

        // No local EC shard - the target is either plain-format or doesn't exist. Top-3 being a
        // *prefix* of the wider top-(k+m) list `isLocal` above passed doesn't mean this node is
        // also IN that top-3: a plain object replicated only to ranks 0-2 must still forward when
        // this node is rank 3+. Reusing the legacy top-3 check here restores that forwarding.
        if let forwarded = try await forwardIfNeeded(req: req, bucketName: bucketName, key: keyPath)
        {
            return forwarded
        }

        // Resolve to a single on-disk path up front - the meta, conditional checks, range
        // math, and body all come off that one file, and large payloads stream from it
        // directly instead of ever being buffered whole in memory.
        let resolved: (path: String, meta: ObjectMeta, payloadOffset: Int, payloadSize: Int)? =
            try await S3Service.offloadBlockingIO(req) {
                var path = try ObjectFileHandler.resolvePath(
                    bucketName: bucketName, key: keyPath, versionId: versionId)
                if path == nil, versionId == "null" {
                    // The "null" version of a never-versioned key lives at the plain path (mirrors
                    // the same fallback in deleteVersion - listings report it as VersionId "null")
                    let plainPath = ObjectFileHandler.storagePath(for: bucketName, key: keyPath)
                    if ObjectFileHandler.keyExists(for: bucketName, key: keyPath, path: plainPath) {
                        path = plainPath
                    }
                }
                guard let path else { return nil }
                let location = try ObjectFileHandler.payloadLocation(path: path)
                return (path, location.meta, location.payloadOffset, location.payloadSize)
            }
        guard let (path, meta, payloadOffset, payloadSize) = resolved else {
            throw S3Error(
                status: .notFound, code: "NoSuchKey",
                message: "The specified key does not exist.", requestId: req.id)
        }

        // A latest-version delete marker means "deleted" (resolvePath already nils this for
        // versionId == nil - kept as a belt-and-suspenders check)
        if meta.isDeleteMarker && versionId == nil {
            throw S3Error(
                status: .notFound, code: "NoSuchKey",
                message: "The specified key does not exist.", requestId: req.id)
        }

        try S3Service.validateConditionalHeaders(req: req, meta: meta)

        let partSelection = try S3Service.partSelection(req: req, meta: meta)
        let byteRange: ByteRange?
        if let partSelection {
            byteRange = partSelection.range
        } else {
            byteRange =
                req.headers.first(name: .range) != nil
                ? try S3RangeParser.parseRange(from: req, fileSize: meta.size) : nil
        }
        let bodyLength = byteRange?.length ?? payloadSize

        if bodyLength > Constants.streamingThreshold {
            let response = S3Service.buildStreamingObjectResponse(
                req: req, meta: meta, path: path, payloadOffset: payloadOffset, range: byteRange)
            // Only on a whole-object GET: the stored checksum covers the whole object, so a client
            // (e.g. aws s3 cp's parallel ranged download) must never validate it against one range.
            if byteRange == nil {
                S3Service.addChecksumHeadersIfRequested(req: req, meta: meta, to: response)
            }
            if let partSelection {
                response.headers.replaceOrAdd(
                    name: S3Service.partsCountHeader, value: String(partSelection.partsCount))
            }
            return await finish(response, meta)
        }

        // Small payloads: one buffered read is cheaper than a threadpool round trip. The
        // response is built from THIS read's metadata (not the earlier lookup's), so headers
        // and body always describe the same snapshot of the file even under a concurrent
        // overwrite - the streaming branch gets the same guarantee from its ETag check.
        let (freshMeta, data) = try await S3Service.offloadBlockingIO(req) {
            try ObjectFileHandler.read(
                from: path, loadData: true,
                range: byteRange.map { ($0.start, $0.end) })
        }
        guard let data else {
            throw S3Error(
                status: .internalServerError, code: "InternalError",
                message: "We encountered an internal error. Please try again.",
                requestId: req.id)
        }
        let response = S3Service.buildVersionedObjectMetadataResponse(
            meta: freshMeta, includeBody: true, data: data, range: byteRange)
        // Whole-object GET only (see the streaming branch above): a ranged response must not carry
        // the whole-object checksum, or a ranged download will validate it against partial bytes.
        if byteRange == nil {
            S3Service.addChecksumHeadersIfRequested(req: req, meta: freshMeta, to: response)
        }
        if let partSelection {
            response.headers.replaceOrAdd(
                name: S3Service.partsCountHeader, value: String(partSelection.partsCount))
        }
        return await finish(response, freshMeta)
    }

    // DELETE /:bucketName/*key
    @Sendable
    func handleObjectDelete(req: Request) async throws -> Response {
        let bucketName = try S3Service.extractBucketName(from: req)
        let keyPath = try S3Service.extractObjectKey(from: req)

        try await S3Service.verifyBucketExists(
            bucketName, app: req.application, requestId: req.id)
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)

        // AbortMultipartUpload must pin to the exact node coordinating this upload's Create,
        // not "any responsible node" - see multipartRoutingDecision's doc comment.
        let isAbortMultipart =
            req.query[String.self, at: "uploadId"] != nil
            && req.query[String.self, at: "versionId"] == nil
        let isTaggingDelete = S3Service.queryParameterNames(from: req.url.query ?? "").contains("tagging")

        // Only a DELETE that will actually *create* a fresh EC delete marker needs the
        // rank-0-pinned, admission-gated EC write routing, since marker creation places a new
        // shard. Every other DELETE - a specific-version removal, a non-versioned/suspended
        // removal, or a plain legacy object - places no new shards and must NOT be blocked by EC
        // admission when the cluster is temporarily below k+m; those route via plain `routeForWrite`.
        let deleteVersionId = req.query[String.self, at: "versionId"]
        let deleteVersioningStatus = await BucketVersioningCache.shared.resolvedStatus(app: req.application, bucket: bucketName)
        let createsErasureCodedMarker =
            deleteVersionId == nil && deleteVersioningStatus == .enabled
        let usesECDestinationRouting =
            !isAbortMultipart && !isTaggingDelete && createsErasureCodedMarker
        let ecConfig = req.application.storage[ClusterErasureCodingConfigKey.self]

        // Cluster routing: one check covers this handler's dispatch tree (AbortMultipartUpload,
        // tagging DELETE, plain object DELETE) - all key off this same (bucketName, keyPath).
        let peers: [ClusterNodeInfo]
        if usesECDestinationRouting, ecConfig != nil {
            switch try await ObjectRoutingService.routeForErasureCodedWrite(
                req: req, bucketName: bucketName, key: keyPath)
            {
            case .notClustered:
                peers = []
            case .local(let localPeers):
                peers = localPeers
            case .forwarded(let response):
                return response
            }
        } else {
            // A permanent version delete runs on the key's primary, like every Object Lock
            // change: the delete and a concurrent PutObjectRetention then meet in one key lock
            // instead of each passing its check on a different node.
            switch try await ObjectRoutingService.routeForWrite(
                req: req, bucketName: bucketName, key: keyPath,
                requirePrimary: isAbortMultipart || (deleteVersionId != nil && !isTaggingDelete))
            {
            case .local(let localPeers):
                peers = localPeers
            case .forwarded(let response):
                return response
            }
        }

        // Check if this is AbortMultipartUpload (DELETE with uploadId, no versionId)
        if let uploadId = req.query[String.self, at: "uploadId"],
            req.query[String.self, at: "versionId"] == nil
        {
            return try await handleAbortMultipartUpload(
                req: req,
                bucketName: bucketName,
                key: keyPath,
                uploadId: uploadId
            )
        }

        // DeleteObjectTagging - distinct from deleting the object/version itself
        if isTaggingDelete {
            return try await handleObjectTaggingDelete(
                req: req, bucketName: bucketName, key: keyPath, peers: peers)
        }

        let versionId = deleteVersionId
        let versioningStatus = deleteVersioningStatus

        // Unlike external replication (below), cluster peers physically hold the exact same
        // version files as this node, so an explicit historical-version delete DOES need to
        // propagate - always fan out, not just for current-object deletes.
        let outcome: S3Service.ObjectDeleteOutcome
        do {
            outcome = try await ClusterReplicationService.coordinateDelete(
                app: req.application, bucketName: bucketName, key: keyPath, versionId: versionId,
                versioningStatus: versioningStatus, peers: peers,
                removal: .delete(
                    bypassGovernance: ObjectLockRequest.bypassesGovernance(req.headers)))
        } catch is ObjectLockedError {
            throw ObjectLockService.denied(requestId: req.id)
        }
        // `aws s3 rm s3://b/folder/` on a folder with no marker object is how clients remove an
        // empty folder; S3 answers 204 either way, so also drop the lingering directory.
        if keyPath.hasSuffix("/") {
            await ClusterReplicationService.pruneEmptyPrefix(
                app: req.application, bucketName: bucketName, prefix: keyPath)
        }

        var headers = HTTPHeaders()
        if let resultVersionId = outcome.versionId {
            headers.add(name: "x-amz-version-id", value: resultVersionId)
        }
        if outcome.isDeleteMarker {
            headers.add(name: "x-amz-delete-marker", value: "true")
        }

        await NotificationService.emit(
            event: outcome.isDeleteMarker ? .objectRemovedDeleteMarkerCreated : .objectRemovedDelete,
            bucketName: bucketName, key: keyPath, size: nil, etag: nil,
            versionId: outcome.versionId,
            requestId: req.id, sourceIP: req.remoteAddress?.ipAddress, app: req.application)
        // A client-specified versionId permanently prunes one historical version - there's no
        // matching version on the replication target to remove (see ReplicationClient.replicateDelete),
        // so only replicate when this deleted the *current* object - and never a delete that is
        // itself replication arriving from another Alarik.
        if versionId == nil, !S3Service.isReplicationWrite(req) {
            await ReplicationService.enqueueDelete(
                app: req.application, bucketName: bucketName, key: keyPath,
                versionId: outcome.versionId)
        }

        return Response(status: .noContent, headers: headers)
    }

    // POST /:bucketName (no key) - currently only used for ?delete (Multi-Object Delete)
    @Sendable
    func handleBucketPost(req: Request) async throws -> Response {
        let bucketName = try S3Service.extractBucketName(from: req)
        let query = req.url.query ?? ""

        try await S3Service.verifyBucketExists(
            bucketName, app: req.application, requestId: req.id)
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)

        if S3Service.queryParameterNames(from: query).contains("delete") {
            return try await handleDeleteObjects(req: req, bucketName: bucketName)
        }

        throw S3Error(
            status: .badRequest, code: "InvalidRequest",
            message: "Invalid POST request", requestId: req.id)
    }

    /// Deletes in a multi-object request that run at once. In a cluster each delete is a
    /// network round trip, so a 1000-key batch was 1000 serial round trips.
    static let multiObjectDeleteConcurrency = 8

    /// Multi-Object Delete - POST /:bucket?delete
    @Sendable
    private func handleDeleteObjects(req: Request, bucketName: String) async throws -> Response {
        let bodyString = try await S3Service.collectBodyString(req: req)

        let (objects, quiet) = try parseDeleteObjectsBody(bodyString, requestId: req.id)

        let versioningStatus = await BucketVersioningCache.shared.resolvedStatus(app: req.application, bucket: bucketName)
        // One header for the whole batch (verified against the DeleteObjects API reference).
        let bypassGovernance = ObjectLockRequest.bypassesGovernance(req.headers)

        enum Outcome {
            case deleted(DeletedEntry)
            case failed(DeleteErrorEntry)
        }

        let deleteOne: @Sendable (DeleteObjectRequestEntry) async -> Outcome = { object in
            guard !object.key.isEmpty else {
                return .failed(
                    DeleteErrorEntry(
                        key: object.key, code: "InvalidArgument",
                        message: "The Key element of an Object cannot be empty."))
            }
            do {
                let outcome = try await ClusterReplicationService.deleteObjectClusterWide(
                    req: req, bucketName: bucketName, key: object.key,
                    versionId: object.versionId, versioningStatus: versioningStatus,
                    bypassGovernance: bypassGovernance)
                if object.key.hasSuffix("/") {
                    await ClusterReplicationService.pruneEmptyPrefix(
                        app: req.application, bucketName: bucketName, prefix: object.key)
                }

                await NotificationService.emit(
                    event: outcome.isDeleteMarker
                        ? .objectRemovedDeleteMarkerCreated : .objectRemovedDelete,
                    bucketName: bucketName, key: object.key, size: nil, etag: nil,
                    versionId: outcome.versionId,
                    requestId: req.id, sourceIP: req.remoteAddress?.ipAddress, app: req.application)
                // See the single-object DELETE handler: a client-specified versionId prunes one
                // historical version, which has no replicable equivalent on the target.
                if object.versionId == nil, !S3Service.isReplicationWrite(req) {
                    await ReplicationService.enqueueDelete(
                        app: req.application, bucketName: bucketName, key: object.key,
                        versionId: outcome.versionId)
                }
                return .deleted(
                    DeletedEntry(
                        key: object.key,
                        versionId: outcome.isDeleteMarker ? nil : outcome.versionId,
                        deleteMarker: outcome.isDeleteMarker ? true : nil,
                        deleteMarkerVersionId: outcome.isDeleteMarker ? outcome.versionId : nil
                    ))
            } catch is ObjectLockedError {
                // A locked version fails on its own; the rest of the batch still goes through.
                return .failed(
                    DeleteErrorEntry(
                        key: object.key, versionId: object.versionId, code: "AccessDenied",
                        message: ObjectLockState.deniedMessage))
            } catch {
                return .failed(
                    DeleteErrorEntry(
                        key: object.key, code: "InternalError",
                        message: "We encountered an internal error. Please try again."))
            }
        }

        // Bounded parallelism, results reported in request order.
        let limiter = AsyncSemaphore(permits: Self.multiObjectDeleteConcurrency)
        var outcomes = [Outcome?](repeating: nil, count: objects.count)
        await withTaskGroup(of: (Int, Outcome).self) { group in
            for (index, object) in objects.enumerated() {
                group.addTask {
                    let outcome = (try? await limiter.withPermit { await deleteOne(object) })
                        ?? .failed(
                            DeleteErrorEntry(
                                key: object.key, code: "InternalError",
                                message: "We encountered an internal error. Please try again."))
                    return (index, outcome)
                }
            }
            for await (index, outcome) in group { outcomes[index] = outcome }
        }

        var deleted: [DeletedEntry] = []
        var errors: [DeleteErrorEntry] = []
        for case let outcome? in outcomes {
            switch outcome {
            case .deleted(let entry): deleted.append(entry)
            case .failed(let entry): errors.append(entry)
            }
        }

        let xmlData = try S3Service.buildDeleteObjectsResponse(
            deleted: quiet ? [] : deleted, errors: errors)
        return S3Service.buildXMLResponse(data: xmlData)
    }

    /// Parses the Multi-Object Delete request XML body:
    /// `<Delete><Quiet>true</Quiet><Object><Key>k</Key><VersionId>v</VersionId></Object>...</Delete>`
    private func parseDeleteObjectsBody(
        _ body: String,
        requestId: String
    ) throws -> (objects: [DeleteObjectRequestEntry], quiet: Bool) {
        let quiet = body.contains("<Quiet>true</Quiet>")

        let objectBlockPattern = #"<Object>(.*?)</Object>"#
        let objectBlockRegex = try NSRegularExpression(
            pattern: objectBlockPattern, options: [.dotMatchesLineSeparators])
        let range = NSRange(body.startIndex..., in: body)

        let objectBlocks = objectBlockRegex.matches(in: body, options: [], range: range)

        guard !objectBlocks.isEmpty else {
            throw S3Error(
                status: .badRequest, code: "MalformedXML",
                message: "The XML you provided was not well-formed.", requestId: requestId)
        }

        guard objectBlocks.count <= 1000 else {
            throw S3Error(
                status: .badRequest, code: "MalformedXML",
                message: "The request contains more keys than are permitted in a single request.",
                requestId: requestId)
        }

        let keyPattern = #"<Key>(.*?)</Key>"#
        let versionIdPattern = #"<VersionId>(.*?)</VersionId>"#
        let keyRegex = try NSRegularExpression(
            pattern: keyPattern, options: [.dotMatchesLineSeparators])
        let versionIdRegex = try NSRegularExpression(
            pattern: versionIdPattern, options: [.dotMatchesLineSeparators])

        var objects: [DeleteObjectRequestEntry] = []

        for objectBlock in objectBlocks {
            guard let blockRange = Range(objectBlock.range(at: 1), in: body) else {
                continue
            }
            let blockContent = String(body[blockRange])
            let blockNSRange = NSRange(blockContent.startIndex..., in: blockContent)

            guard
                let keyMatch = keyRegex.firstMatch(
                    in: blockContent, options: [], range: blockNSRange),
                let keyRange = Range(keyMatch.range(at: 1), in: blockContent)
            else {
                continue
            }
            let key = String(blockContent[keyRange]).xmlUnescaped

            var versionId: String? = nil
            if let versionIdMatch = versionIdRegex.firstMatch(
                in: blockContent, options: [], range: blockNSRange),
                let versionIdRange = Range(versionIdMatch.range(at: 1), in: blockContent)
            {
                versionId = String(blockContent[versionIdRange]).xmlUnescaped
            }

            objects.append(DeleteObjectRequestEntry(key: key, versionId: versionId))
        }

        return (objects, quiet)
    }

    /// Handles POST /:bucketName/*key
    /// - ?uploads → CreateMultipartUpload
    /// - ?uploadId=X → CompleteMultipartUpload
    @Sendable
    func handleObjectPost(req: Request) async throws -> Response {
        let bucketName = try S3Service.extractBucketName(from: req)
        let keyPath = try S3Service.extractObjectKey(from: req)
        let query = req.url.query ?? ""

        try await S3Service.verifyBucketExists(
            bucketName, app: req.application, requestId: req.id)
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)

        // Cluster routing: this whole handler is multipart create/complete, so every request
        // through it pins to the primary responsible node specifically (multipartRoutingDecision,
        // not routingDecision) - forwarding a create/uploadPart/complete/abort sequence to
        // different-but-each-individually-"responsible" nodes would split a single upload's
        // parts across nodes with no way to reassemble them, so the whole lifecycle must land on
        // the identical node throughout.
        let peers: [ClusterNodeInfo]
        switch try await ObjectRoutingService.routeForWrite(
            req: req, bucketName: bucketName, key: keyPath, requirePrimary: true)
        {
        case .local(let localPeers):
            peers = localPeers
        case .forwarded(let response):
            return response
        }

        // POST ?uploads → CreateMultipartUpload
        if S3Service.queryParameterNames(from: query).contains("uploads") {
            return try await handleCreateMultipartUpload(req: req, bucketName: bucketName, key: keyPath)
        }

        // POST ?uploadId=X → CompleteMultipartUpload
        if let uploadId = req.query[String.self, at: "uploadId"] {
            return try await handleCompleteMultipartUpload(
                req: req, bucketName: bucketName, key: keyPath, uploadId: uploadId, peers: peers)
        }

        throw S3Error(
            status: .badRequest, code: "InvalidRequest",
            message: "Invalid POST request", requestId: req.id)
    }

    /// CreateMultipartUpload - POST /:bucket/:key?uploads
    @Sendable
    private func handleCreateMultipartUpload(
        req: Request,
        bucketName: String,
        key: String
    ) async throws -> Response {
        guard !key.isEmpty else {
            throw S3Error(
                status: .badRequest, code: "InvalidArgument",
                message: "Invalid argument", requestId: req.id)
        }

        let contentType = req.headers.contentType?.description ?? "application/octet-stream"

        // Extract custom metadata headers
        var metadata: [String: String] = [:]
        for (name, value) in req.headers {
            if name.lowercased().hasPrefix("x-amz-meta-") {
                let metaKey = String(name.dropFirst("x-amz-meta-".count)).lowercased()
                metadata[metaKey] = value
            }
        }

        // The checksum algorithm (if any) is pinned here for the whole upload - each part must use
        // it, and CompleteMultipartUpload combines the parts into the object's checksum. The
        // optional x-amz-checksum-type (FULL_OBJECT / COMPOSITE) is honored where the algorithm
        // allows a choice.
        let checksumAlgorithm = S3Service.requestedChecksumAlgorithm(req)
        let checksumType = req.headers.first(name: "x-amz-checksum-type")?.uppercased()

        // Lock headers are given once, here, and kept with the upload until it completes
        // (verified against the CreateMultipartUpload API reference).
        let objectLock = try await ObjectLockService.newVersionLock(
            req: req, bucketName: bucketName, requiresChecksum: false
        ).request

        let storedHeaders = S3Service.storedObjectHeaders(from: req.headers)
        let userMetadata = metadata
        let isReplica = S3Service.isReplicationWrite(req)
        let uploadId = try await S3Service.offloadBlockingIO(req) {
            try MultipartFileHandler.createUpload(
                bucketName: bucketName,
                key: key,
                contentType: contentType,
                metadata: userMetadata,
                checksumAlgorithm: checksumAlgorithm,
                checksumType: checksumType,
                httpHeaders: storedHeaders,
                replicationStatus: isReplica ? S3Service.replicaStatus : nil,
                objectLock: objectLock
            )
        }

        let xml = """
            <?xml version="1.0" encoding="UTF-8"?>
            <InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                <Bucket>\(bucketName.xmlEscaped)</Bucket>
                <Key>\(key.xmlEscaped)</Key>
                <UploadId>\(uploadId)</UploadId>
            </InitiateMultipartUploadResult>
            """

        let response = S3Service.buildXMLResponse(data: Data(xml.utf8))
        if let checksumAlgorithm {
            response.headers.replaceOrAdd(
                name: "x-amz-checksum-algorithm", value: checksumAlgorithm.uppercased())
        }
        return response
    }

    /// CompleteMultipartUpload - POST /:bucket/:key?uploadId=X
    @Sendable
    private func handleCompleteMultipartUpload(
        req: Request,
        bucketName: String,
        key: String,
        uploadId: String,
        peers: [ClusterNodeInfo] = []
    ) async throws -> Response {
        // Verify upload exists
        guard MultipartFileHandler.uploadExists(bucketName: bucketName, uploadId: uploadId) else {
            throw S3Error(
                status: .notFound, code: "NoSuchUpload",
                message: "The specified upload does not exist.", requestId: req.id)
        }

        // Parse the CompleteMultipartUpload XML body
        let bodyString = try await S3Service.collectBodyString(req: req)

        let parts = try S3Service.parseCompleteMultipartBody(bodyString, requestId: req.id)

        let completion: MultipartCompletion
        do {
            completion = try await Self.completeMultipartUpload(
                req: req, bucketName: bucketName, key: key, uploadId: uploadId, parts: parts,
                peers: peers)
        } catch let error as MultipartError {
            // Only the multipart layer's deliberate client faults become 4xx. Anything else
            // (disk full, IO errors) is a server fault and must not be reported as InvalidPart.
            throw S3Error(status: error.status, code: error.s3Code, message: error.message, requestId: req.id)
        }
        let etag = completion.etag
        let versionId = completion.versionId
        let objectChecksum = completion.checksum

        // Build response headers
        var headers = HTTPHeaders()
        headers.add(name: .contentType, value: "application/xml")
        if let versionId = versionId {
            headers.add(name: "x-amz-version-id", value: versionId)
        }
        S3Service.addChecksumHeaders(objectChecksum, to: &headers)

        // The COMPOSITE object checksum is also reported in the result body, as
        // `<Checksum{ALGO}>value-N</Checksum{ALGO}>` plus `<ChecksumType>COMPOSITE</ChecksumType>`.
        var checksumXML = ""
        if let objectChecksum {
            checksumXML = """
                    <Checksum\(objectChecksum.algorithm.uppercased())>\(objectChecksum.value)</Checksum\(objectChecksum.algorithm.uppercased())>
                    <ChecksumType>\(objectChecksum.type.rawValue)</ChecksumType>
                """
        }

        // Build XML response
        let location = "/\(bucketName)/\(key)"
        let xml = """
            <?xml version="1.0" encoding="UTF-8"?>
            <CompleteMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                <Location>\(location.xmlEscaped)</Location>
                <Bucket>\(bucketName.xmlEscaped)</Bucket>
                <Key>\(key.xmlEscaped)</Key>
                <ETag>"\(etag)"</ETag>
            \(checksumXML)</CompleteMultipartUploadResult>
            """

        return Response(status: .ok, headers: headers, body: .init(string: xml))
    }


    struct MultipartCompletion {
        let etag: String
        let size: Int
        let versionId: String?
        let checksum: ObjectChecksum?
    }

    /// Assembles a multipart upload into the final object and runs every post-write side effect
    /// (notification, bucket replication, cluster replication). Shared by the S3
    /// CompleteMultipartUpload handler and the console's chunked upload
    /// (`InternalObjectController.completeMultipartUpload`, issue #21) so both produce an
    /// identical object. Must run on the upload's rank-0 node (see `multipartRoutingDecision`);
    /// every request in the upload's lifecycle already landed there, so EC eligibility can be
    /// checked fresh without extra forwarding. Part/order problems surface as the `NSError`s
    /// `MultipartFileHandler` throws; EC unavailability as an `S3Error`.
    static func completeMultipartUpload(
        req: Request, bucketName: String, key: String, uploadId: String,
        parts: [(partNumber: Int, etag: String)], peers: [ClusterNodeInfo]
    ) async throws -> MultipartCompletion {
        let versioningStatus = await BucketVersioningCache.shared.resolvedStatus(
            app: req.application, bucket: bucketName)

        // Streams every part into the final object and fsyncs before returning - real blocking
        // file IO, offloaded to the blocking-IO thread pool rather than tying up the async
        // executor for a potentially multi-gigabyte assembly.
        // Taken aside first, so a concurrent completion of the same id cannot read parts this
        // one is about to delete. Released on any failure so the client can repair and retry.
        let claim = try await S3Service.offloadBlockingIO(req) {
            try MultipartFileHandler.claimForCompletion(bucketName: bucketName, uploadId: uploadId)
        }
        do {
            return try await completeClaimedUpload(
                req: req, claim: claim, key: key, parts: parts, peers: peers,
                versioningStatus: versioningStatus)
        } catch {
            try? await S3Service.offloadBlockingIO(req) { claim.release() }
            throw error
        }
    }

    private static func completeClaimedUpload(
        req: Request, claim: MultipartFileHandler.CompletionClaim, key: String,
        parts: [(partNumber: Int, etag: String)], peers: [ClusterNodeInfo],
        versioningStatus: VersioningStatus
    ) async throws -> MultipartCompletion {
        let bucketName = claim.bucketName
        // The bucket's default retention applies from completion, when the version comes into
        // being - also to an upload started before the default was set.
        let bucketLock = try await ObjectLockService.configuration(
            app: req.application, bucketName: bucketName, requestId: req.id)
        var usedEC = false
        let etag: String
        let versionId: String?
        let finalSize: Int
        let objectChecksum: ObjectChecksum?
        if let ecConfig = req.application.storage[ClusterErasureCodingConfigKey.self],
            case .local(let ecPeers) = try await ObjectRoutingService.erasureCodedRoutingDecision(
                req: req, bucketName: bucketName, key: key)
        {
            let plan = try await S3Service.offloadBlockingIO(req) {
                try MultipartFileHandler.prepareCompletion(
                    claim: claim, parts: parts, bucketLock: bucketLock)
            }
            let (mintedVersionId, versionedMeta, priorLatestVersionId) = try await S3Service.offloadBlockingIO(req) {
                try Self.prepareErasureCodedVersionedWrite(
                    metadata: plan.objectMeta, bucketName: bucketName, key: key,
                    versioningStatus: versioningStatus)
            }
            do {
                try await ErasureCodedWriteCoordinator.write(
                    app: req.application, bucketName: bucketName, key: key,
                    objectMeta: versionedMeta, payloadSources: plan.payloadSources,
                    peers: ecPeers, ecConfig: (ecConfig.dataShards, ecConfig.parityShards),
                    priorLatestVersionId: priorLatestVersionId)
            } catch let error as ErasureCodedCoordinatorError {
                throw S3Error(
                    status: .serviceUnavailable, code: "ServiceUnavailable",
                    message: "\(error)", requestId: req.id)
            }
            if let mintedVersionId {
                try await S3Service.offloadBlockingIO(req) {
                    try ObjectFileHandler.updateLatestPointer(
                        bucketName: bucketName, key: key, versionId: mintedVersionId)
                }
            }
            versionId = mintedVersionId
            try await S3Service.offloadBlockingIO(req) { try claim.discard() }
            etag = plan.etag
            finalSize = plan.totalSize
            objectChecksum = plan.objectMeta.checksum
            usedEC = true
        } else {
            let result = try await S3Service.offloadBlockingIO(req) {
                try MultipartFileHandler.completeUpload(
                    claim: claim, parts: parts, versioningStatus: versioningStatus,
                    bucketLock: bucketLock)
            }
            etag = result.etag
            versionId = result.versionId
            finalSize = result.size
            objectChecksum = result.checksum
        }

        await NotificationService.emit(
            event: .objectCreatedCompleteMultipartUpload, bucketName: bucketName, key: key,
            size: finalSize, etag: etag, versionId: versionId,
            requestId: req.id, sourceIP: req.remoteAddress?.ipAddress, app: req.application)
        if !S3Service.isReplicationWrite(req) {
            await ReplicationService.enqueuePut(
                app: req.application, bucketName: bucketName, key: key, versionId: versionId)
        }
        if !usedEC {
            await ClusterReplicationService.replicateWrite(
                app: req.application, bucketName: bucketName, key: key, versionId: versionId,
                operation: .put, peers: peers)
        }
        return MultipartCompletion(
            etag: etag, size: finalSize, versionId: versionId, checksum: objectChecksum)
    }

    /// UploadPart - handled in handleObjectPut when partNumber & uploadId are present
    @Sendable
    private func handleUploadPart(
        req: Request,
        bucketName: String,
        key: String,
        uploadId: String,
        partNumber: Int,
        authInfo: S3AuthInfo
    ) async throws -> Response {
        // Verify upload exists
        guard MultipartFileHandler.uploadExists(bucketName: bucketName, uploadId: uploadId) else {
            throw S3Error(
                status: .notFound, code: "NoSuchUpload",
                message: "The specified upload does not exist.", requestId: req.id)
        }

        // Validate part number
        guard partNumber >= 1 && partNumber <= 10000 else {
            throw S3Error(
                status: .badRequest, code: "InvalidArgument",
                message: "Part number must be between 1 and 10000.", requestId: req.id)
        }

        // Stream the part body to a spool file (bounded memory, incremental digests and
        // chunk-signature verification - same treatment as a plain PutObject body)
        let spooled = try await StreamingBodySpooler.spool(req: req, authInfo: authInfo)
        defer { spooled.cleanup() }

        // A zero-byte part is accepted, as on S3; whether it is allowed where it sits is
        // decided at CompleteMultipartUpload (only the last part may be under the minimum).

        // Validate Content-MD5 if provided
        try S3Service.validateContentMD5(req: req, spooled: spooled)

        // Small parts write directly from memory; large ones were spooled to disk and the
        // spool file becomes the part file via rename - no copy at all. Real blocking file
        // IO either way, so it's offloaded to the blocking-IO thread pool.
        let storage = spooled.storage
        // The part's per-part checksum (base64 raw digest) feeds the object's COMPOSITE checksum
        // at CompleteMultipartUpload; store it alongside the part.
        let partChecksum = spooled.checksum?.value
        let etag: String = try await S3Service.offloadBlockingIO(req) {
            switch storage {
            case .memory(let data):
                return try MultipartFileHandler.writePart(
                    bucketName: bucketName,
                    uploadId: uploadId,
                    partNumber: partNumber,
                    data: data,
                    checksum: partChecksum
                )
            case .file(let spoolPath):
                return try MultipartFileHandler.writePartStreamed(
                    bucketName: bucketName,
                    uploadId: uploadId,
                    partNumber: partNumber,
                    spoolPath: spoolPath,
                    etag: spooled.md5Hex,
                    size: spooled.size,
                    checksum: partChecksum
                )
            }
        }

        var headers = HTTPHeaders()
        headers.add(name: "ETag", value: S3Service.quoteETag(etag))
        // Echo the part checksum (no type header at part level, matching S3).
        S3Service.addChecksumHeaders(spooled.checksum, to: &headers, includeType: false)

        return Response(status: .ok, headers: headers)
    }

    /// UploadPartCopy - PUT /:bucket/:key?partNumber=X&uploadId=Y with an x-amz-copy-source header.
    /// Copies (a range of) another object's data into a part of an in-progress multipart upload.
    @Sendable
    private func handleUploadPartCopy(
        req: Request,
        destinationBucket: String,
        uploadId: String,
        partNumber: Int,
        copySource: CopySource
    ) async throws -> Response {
        guard MultipartFileHandler.uploadExists(bucketName: destinationBucket, uploadId: uploadId)
        else {
            throw S3Error(
                status: .notFound, code: "NoSuchUpload",
                message: "The specified upload does not exist.", requestId: req.id)
        }

        guard partNumber >= 1 && partNumber <= 10000 else {
            throw S3Error(
                status: .badRequest, code: "InvalidArgument",
                message: "Part number must be between 1 and 10000.", requestId: req.id)
        }

        try await S3Service.verifyBucketExists(
            copySource.bucketName, app: req.application, requestId: req.id)

        // Authenticate access to the source bucket
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: copySource.bucketName)

        // Resolve the source straight to its on-disk file (fetching it from a peer first if
        // this node doesn't hold it) - the copied region is streamed file-to-file in fixed
        // windows, never buffered whole.
        let (sourceMeta, sourcePath, sourcePayloadOffset, sourcePayloadSize, cleanupSource) =
            try await resolveCopySource(
                req: req, bucketName: copySource.bucketName, key: copySource.key,
                versionId: copySource.versionId)
        defer { cleanupSource() }

        // Validate copy conditions (x-amz-copy-source-if-match, etc.)
        try S3Service.validateCopyConditions(req: req, sourceMeta: sourceMeta)

        // Optional partial copy via x-amz-copy-source-range: "bytes=start-end"
        let copyOffset: Int
        let copySize: Int
        if let rangeHeader = req.headers.first(name: "x-amz-copy-source-range") {
            guard
                let range = S3RangeParser.parseRangeHeader(rangeHeader, fileSize: sourceMeta.size)
            else {
                throw S3Error(
                    status: .badRequest, code: "InvalidArgument",
                    message: "The x-amz-copy-source-range value is invalid.", requestId: req.id)
            }
            copyOffset = sourcePayloadOffset + range.start
            copySize = range.length
        } else {
            copyOffset = sourcePayloadOffset
            copySize = sourcePayloadSize
        }

        let (etag, partChecksum) = try await S3Service.offloadBlockingIO(req) {
            try MultipartFileHandler.writePartFromFile(
                bucketName: destinationBucket,
                uploadId: uploadId,
                partNumber: partNumber,
                sourcePath: sourcePath,
                sourceOffset: copyOffset,
                sourceSize: copySize,
                checksumAlgorithm: MultipartFileHandler.uploadChecksumAlgorithm(
                    bucketName: destinationBucket, uploadId: uploadId)
            )
        }

        var copyChecksumXML = ""
        if let partChecksum {
            let tag = "Checksum\(partChecksum.algorithm.uppercased())"
            copyChecksumXML = "\n    <\(tag)>\(partChecksum.value)</\(tag)>"
        }

        let xml = """
            <?xml version="1.0" encoding="UTF-8"?>
            <CopyPartResult>
                <LastModified>\(sourceMeta.updatedAt.iso8601String)</LastModified>
                <ETag>"\(etag)"</ETag>\(copyChecksumXML)
            </CopyPartResult>
            """

        let response = S3Service.buildXMLResponse(data: Data(xml.utf8))
        if let sourceVersionId = sourceMeta.versionId {
            response.headers.add(name: "x-amz-copy-source-version-id", value: sourceVersionId)
        }
        return response
    }

    /// AbortMultipartUpload - DELETE /:bucket/:key?uploadId=X
    @Sendable
    private func handleAbortMultipartUpload(
        req: Request,
        bucketName: String,
        key: String,
        uploadId: String
    ) async throws -> Response {
        // Verify upload exists
        guard MultipartFileHandler.uploadExists(bucketName: bucketName, uploadId: uploadId) else {
            throw S3Error(
                status: .notFound, code: "NoSuchUpload",
                message: "The specified upload does not exist.", requestId: req.id)
        }

        // Deletes every part file in the upload directory - a real (if usually small) batch
        // of unlink syscalls, offloaded like every other write/delete path here.
        try await S3Service.offloadBlockingIO(req) {
            try MultipartFileHandler.abortUpload(bucketName: bucketName, uploadId: uploadId)
        }

        return Response(status: .noContent)
    }

    /// ListParts - GET /:bucket/:key?uploadId=X
    @Sendable
    private func handleListParts(
        req: Request,
        bucketName: String,
        key: String,
        uploadId: String
    ) async throws -> Response {
        // Verify upload exists - a missing/aborted upload must surface as NoSuchUpload,
        // not as whatever the file layer throws (which would become a 500)
        guard MultipartFileHandler.uploadExists(bucketName: bucketName, uploadId: uploadId) else {
            throw S3Error(
                status: .notFound, code: "NoSuchUpload",
                message: "The specified upload does not exist.", requestId: req.id)
        }

        let maxParts = try S3Service.listLimit(from: req, name: "max-parts")
        let partNumberMarker = req.query[Int.self, at: "part-number-marker"] ?? 0

        let (parts, isTruncated, nextPartNumberMarker, checksumAlgorithm) =
            try await S3Service.offloadBlockingIO(req) {
                let listed = try MultipartFileHandler.listParts(
                    bucketName: bucketName,
                    uploadId: uploadId,
                    maxParts: maxParts,
                    partNumberMarker: partNumberMarker
                )
                // When the upload pinned a checksum algorithm, ListParts reports the algorithm and
                // each part's stored checksum (as a `Checksum<ALGO>` element).
                let algorithm = MultipartFileHandler.uploadChecksumAlgorithm(
                    bucketName: bucketName, uploadId: uploadId)
                return (listed.parts, listed.isTruncated, listed.nextPartNumberMarker, algorithm)
            }
        let checksumTag = checksumAlgorithm.map { "Checksum\($0.uppercased())" }

        // Build XML response
        var partsXml = ""
        for part in parts {
            var partChecksumXml = ""
            if let checksumTag, let value = part.checksum {
                partChecksumXml = "\n                <\(checksumTag)>\(value)</\(checksumTag)>"
            }
            partsXml += """
                    <Part>
                        <PartNumber>\(part.partNumber)</PartNumber>
                        <LastModified>\(part.lastModified.iso8601String)</LastModified>
                        <ETag>"\(part.etag)"</ETag>
                        <Size>\(part.size)</Size>\(partChecksumXml)
                    </Part>
                """
        }

        let algorithmXml =
            checksumAlgorithm.map { "\n    <ChecksumAlgorithm>\($0.uppercased())</ChecksumAlgorithm>" }
            ?? ""
        let owner = await S3Service.bucketOwner(app: req.application, bucketName: bucketName)
        let ownerXml = owner.map { "\n    <Initiator>\($0.xml)</Initiator>\n    <Owner>\($0.xml)</Owner>" } ?? ""
        let xml = """
            <?xml version="1.0" encoding="UTF-8"?>
            <ListPartsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                <Bucket>\(bucketName.xmlEscaped)</Bucket>
                <Key>\(key.xmlEscaped)</Key>
                <UploadId>\(uploadId)</UploadId>
                <PartNumberMarker>\(partNumberMarker)</PartNumberMarker>
                <NextPartNumberMarker>\(nextPartNumberMarker ?? 0)</NextPartNumberMarker>
                <MaxParts>\(maxParts)</MaxParts>
                <IsTruncated>\(isTruncated)</IsTruncated>\(algorithmXml)\(ownerXml)
                <StorageClass>STANDARD</StorageClass>
            \(partsXml)
            </ListPartsResult>
            """

        return S3Service.buildXMLResponse(data: Data(xml.utf8))
    }

    /// GetObjectAttributes - GET /:bucket/:key?attributes. Returns the subset of object attributes
    /// named in the `x-amz-object-attributes` header. Resolves the object exactly like HeadObject.
    @Sendable
    private func handleGetObjectAttributes(
        req: Request, bucketName: String, key: String
    ) async throws -> Response {
        _ = try await S3Service.authenticateWithCache(req: req, bucketName: bucketName)
        let versionId = req.query[String.self, at: "versionId"]

        let (isLocal, candidates, responsible) =
            await ObjectRoutingService.erasureCodedReadPlacement(
                req: req, bucketName: bucketName, key: key)
        if !isLocal {
            return try await ClusterForwardingClient.forward(req: req, candidates: candidates)
        }
        if !(await Self.hasLocalECShard(
            req: req, bucketName: bucketName, key: key, versionId: versionId,
            responsible: responsible)),
            let forwarded = try await forwardIfNeeded(req: req, bucketName: bucketName, key: key)
        {
            return forwarded
        }

        let meta = try await Self.resolveObjectMetaEitherFormat(
            req: req, bucketName: bucketName, key: key, versionId: versionId,
            responsible: responsible)
        if meta.isDeleteMarker && versionId == nil {
            throw S3Error(
                status: .notFound, code: "NoSuchKey",
                message: "The specified key does not exist.", requestId: req.id)
        }

        let requested = Set(
            (req.headers.first(name: "x-amz-object-attributes") ?? "")
                .split(separator: ",").map { $0.trimmingCharacters(in: .whitespaces) })

        var body = ""
        if requested.contains("ETag") {
            body += "\n    <ETag>\(meta.etag)</ETag>"
        }
        if requested.contains("Checksum"), let checksum = meta.checksum {
            let tag = "Checksum\(checksum.algorithm.uppercased())"
            body +=
                "\n    <Checksum><\(tag)>\(checksum.value)</\(tag)>"
                + "<ChecksumType>\(checksum.type.rawValue)</ChecksumType></Checksum>"
        }
        if requested.contains("ObjectParts") {
            body += Self.objectPartsXML(meta: meta)
        }
        if requested.contains("StorageClass") {
            body += "\n    <StorageClass>STANDARD</StorageClass>"
        }
        if requested.contains("ObjectSize") {
            body += "\n    <ObjectSize>\(meta.size)</ObjectSize>"
        }

        let xml = """
            <?xml version="1.0" encoding="UTF-8"?>
            <GetObjectAttributesOutput xmlns="http://s3.amazonaws.com/doc/2006-03-01/">\(body)
            </GetObjectAttributesOutput>
            """
        var headers = HTTPHeaders()
        headers.add(name: .contentType, value: "application/xml")
        headers.add(name: "Last-Modified", value: meta.updatedAt.rfc1123String)
        if let versionId = meta.versionId {
            headers.add(name: "x-amz-version-id", value: versionId)
        }
        return Response(status: .ok, headers: headers, body: .init(string: xml))
    }

    /// The `<ObjectParts>` block for GetObjectAttributes: full per-part detail when we retained it
    /// (checksummed multipart objects), otherwise just the count parsed from the multipart ETag.
    private static func objectPartsXML(meta: ObjectMeta) -> String {
        if let parts = meta.parts {
            let algorithm = meta.checksum?.algorithm.uppercased()
            var partsBody = ""
            for part in parts {
                var partChecksum = ""
                if let algorithm, let value = part.checksum {
                    partChecksum = "<Checksum\(algorithm)>\(value)</Checksum\(algorithm)>"
                }
                partsBody +=
                    "\n        <Part><PartNumber>\(part.partNumber)</PartNumber>"
                    + "<Size>\(part.size)</Size>\(partChecksum)</Part>"
            }
            return """

                    <ObjectParts>
                        <TotalPartsCount>\(parts.count)</TotalPartsCount>
                        <PartNumberMarker>0</PartNumberMarker>
                        <MaxParts>\(parts.count)</MaxParts>
                        <IsTruncated>false</IsTruncated>\(partsBody)
                    </ObjectParts>
                """
        }
        // A multipart object without retained per-part detail: report the count from the ETag.
        if meta.etag.contains("-"), let count = Int(meta.etag.split(separator: "-").last ?? "") {
            return "\n    <ObjectParts><TotalPartsCount>\(count)</TotalPartsCount></ObjectParts>"
        }
        return ""
    }

    /// ListMultipartUploads - GET /:bucket?uploads
    @Sendable
    private func handleListMultipartUploads(req: Request, bucketName: String) async throws
        -> Response
    {
        let prefix = req.query[String.self, at: "prefix"] ?? ""
        let delimiter = req.query[String.self, at: "delimiter"]
        let keyMarker = req.query[String.self, at: "key-marker"]
        let uploadIdMarker = req.query[String.self, at: "upload-id-marker"]
        let maxUploads = try S3Service.listLimit(from: req, name: "max-uploads")

        let (allUploads, isTruncated, nextKeyMarker, nextUploadIdMarker) =
            try await ClusterListingService.listUploads(
                req: req,
                bucketName: bucketName,
                prefix: prefix,
                keyMarker: keyMarker,
                uploadIdMarker: uploadIdMarker,
                maxUploads: maxUploads
            )

        // A delimiter rolls uploads below a "folder" up into CommonPrefixes, like ListObjects.
        var uploads: [MultipartUploadMeta] = []
        var commonPrefixes: [String] = []
        for upload in allUploads {
            if let commonPrefix = ObjectFileHandler.commonPrefix(of: upload.key, prefix: prefix, delimiter: delimiter) {
                if !commonPrefixes.contains(commonPrefix) { commonPrefixes.append(commonPrefix) }
            } else {
                uploads.append(upload)
            }
        }

        let owner = await S3Service.bucketOwner(app: req.application, bucketName: bucketName)
        let ownerXml = owner.map { "\n            <Initiator>\($0.xml)</Initiator>\n            <Owner>\($0.xml)</Owner>" } ?? ""
        var uploadsXml = ""
        for upload in uploads {
            uploadsXml += """
                    <Upload>
                        <Key>\(upload.key.xmlEscaped)</Key>
                        <UploadId>\(upload.uploadId)</UploadId>\(ownerXml)
                        <StorageClass>STANDARD</StorageClass>
                        <Initiated>\(upload.initiated.iso8601String)</Initiated>
                    </Upload>
                """
        }
        for commonPrefix in commonPrefixes {
            uploadsXml += """
                    <CommonPrefixes>
                        <Prefix>\(commonPrefix.xmlEscaped)</Prefix>
                    </CommonPrefixes>
                """
        }
        let delimiterXml = delimiter.map { "\n    <Delimiter>\($0.xmlEscaped)</Delimiter>" } ?? ""

        let xml = """
            <?xml version="1.0" encoding="UTF-8"?>
            <ListMultipartUploadsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                <Bucket>\(bucketName.xmlEscaped)</Bucket>
                <KeyMarker>\((keyMarker ?? "").xmlEscaped)</KeyMarker>
                <UploadIdMarker>\((uploadIdMarker ?? "").xmlEscaped)</UploadIdMarker>
                <NextKeyMarker>\((nextKeyMarker ?? "").xmlEscaped)</NextKeyMarker>
                <NextUploadIdMarker>\((nextUploadIdMarker ?? "").xmlEscaped)</NextUploadIdMarker>
                <MaxUploads>\(maxUploads)</MaxUploads>
                <IsTruncated>\(isTruncated)</IsTruncated>
                <Prefix>\(prefix.xmlEscaped)</Prefix>\(delimiterXml)
            \(uploadsXml)
            </ListMultipartUploadsResult>
            """

        return S3Service.buildXMLResponse(data: Data(xml.utf8))
    }
}
