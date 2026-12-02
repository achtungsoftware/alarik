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
import Vapor
import XMLCoder

struct CopySource {
    let bucketName: String
    let key: String
    let versionId: String?
}

struct ListObjectsParams {
    let bucketName: String
    let prefix: String
    let delimiter: String?
    let maxKeys: Int
    let marker: String?
    let isV2: Bool
    let startAfter: String?
    let continuationToken: String?
    /// `encoding-type=url`: keys, prefixes and markers in the response are percent-encoded.
    let urlEncodeKeys: Bool
    /// V2 only returns `Owner` on request (`fetch-owner=true`); V1 always does.
    let fetchOwner: Bool
}

struct S3Service {
    /// Runs synchronous, disk-blocking work (open/write/fsync/rename/unlink - everything
    /// `AtomicObjectWriter` and its callers in `ObjectFileHandler`/`MultipartFileHandler` do)
    /// on Vapor's dedicated blocking-IO thread pool instead of the calling Task's executor.
    ///
    /// Without this, that work runs on Swift's default global concurrent executor - the pool
    /// every async route handler in the process shares, sized to the CPU core count. A CPU
    /// profile of a PUT-heavy benchmark caught this directly: `F_FULLFSYNC` alone costs
    /// several milliseconds, and a dozen concurrent PUTs was enough to keep every executor
    /// thread parked in-kernel doing disk flushes, which doesn't just slow down other PUTs -
    /// it stalls *any* async work anywhere in the process waiting for that same executor.
    /// `NIOThreadPool` exists precisely so blocking calls have somewhere to go that isn't it.
    static func offloadBlockingIO<T: Sendable>(
        _ app: Application, _ work: @escaping @Sendable () throws -> T
    ) async throws -> T {
        try await app.threadPool.runIfActive(work)
    }

    static func offloadBlockingIO<T: Sendable>(
        _ req: Request, _ work: @escaping @Sendable () throws -> T
    ) async throws -> T {
        try await offloadBlockingIO(req.application, work)
    }

    static func extractBucketName(from req: Request) throws -> String {
        guard let bucketName = req.parameters.get("bucketName") else {
            throw S3Error(
                status: .badRequest, code: "InvalidArgument",
                message: "Invalid argument", requestId: req.id)
        }
        return bucketName
    }

    /// Header a replicating Alarik sends with every request to its target (`ReplicationClient`),
    /// carrying the source bucket's name.
    static let replicationSourceHeader = "x-alarik-replication-source"
    /// `ObjectMeta.replicationStatus` of a version that arrived through bucket replication.
    static let replicaStatus = "REPLICA"

    /// Whether this write or delete was issued by another Alarik's bucket replication. Such a
    /// change is stored as a replica and never replicated onward: two buckets replicating to
    /// each other would otherwise bounce every version back and forth forever. Any client may
    /// set the header; all it can do is keep the caller's own write from being replicated.
    static func isReplicationWrite(_ req: Request) -> Bool {
        req.headers.first(name: replicationSourceHeader) != nil
    }

    /// The object key of the request, checked against `ObjectKeyValidation` before any handler
    /// turns it into a path.
    static func extractObjectKey(from req: Request) throws -> String {
        var key = req.parameters.getCatchall().joined(separator: "/")
        // The catch-all drops a trailing empty component, turning the folder key `docs/` into
        // the plain key `docs` - a folder marker would be stored (and later deleted) under the
        // wrong name. The raw path still carries the slash (issue #25).
        if !key.isEmpty, req.url.path.hasSuffix("/") { key += "/" }
        // Already percent-decoded: RoutingKit decodes catch-all components when it matches
        // them. Decoding again turned a literal `%20` in a key into a space.
        try ObjectKeyValidation.validate(key, requestId: req.id)
        return key
    }

    /// Existence comes from the `buckets` projection (cache, then store), NOT from the
    /// access-key→bucket map: that map only contains buckets some access key can reach, so a
    /// bucket whose owner has never created an access key would read as nonexistent (issue #16).
    /// A store that cannot be read answers 503, never 404 - a 404 tells an S3 client the bucket
    /// was deleted, which is a different and far more destructive statement than "try again".
    static func verifyBucketExists(_ bucketName: String, app: Application, requestId: String)
        async throws
    {
        switch await BucketVersioningCache.shared.existence(app: app, bucket: bucketName) {
        case .found:
            return
        case .absent:
            throw S3Error(
                status: .notFound, code: "NoSuchBucket",
                message: "The specified bucket does not exist.", requestId: requestId)
        case .unavailable:
            throw S3Error(
                status: .serviceUnavailable, code: "ServiceUnavailable",
                message: "The bucket's metadata could not be read right now - please retry.",
                requestId: requestId)
        }
    }

    static func buildXMLResponse(data: Data, status: HTTPStatus = .ok) -> Response {
        let response = Response(status: status, body: .init(data: data))
        response.headers.contentType = .xml
        return response
    }

    static func buildStandardResponse(status: HTTPStatus = .ok, requestId: String? = nil)
        -> Response
    {
        let response = Response(status: status)
        if let requestId = requestId {
            response.headers.add(name: "x-amz-request-id", value: requestId)
        }
        return response
    }

    /// Builds a GET response whose body is streamed straight from the object file - memory
    /// stays bounded no matter how large the object is. Everything else (headers, status,
    /// 206 handling) matches `buildObjectMetadataResponse` exactly.
    ///
    /// The stream opens its own file descriptor and re-parses the `.obj` header from it, so
    /// the entire body comes from one consistent snapshot of the file: if the object is
    /// overwritten mid-download, the open fd keeps the original inode (the overwrite is a
    /// rename), and an overwrite that lands between the handler's metadata read and the
    /// stream's open is caught by the ETag check below before any payload byte is sent.
    static func buildStreamingObjectResponse(
        req: Request,
        meta: ObjectMeta,
        path: String,
        payloadOffset: Int,
        range: ByteRange? = nil
    ) -> Response {
        let start = range?.start ?? 0
        let length = range?.length ?? meta.size
        let expectedETag = meta.etag

        let response = buildObjectMetadataResponse(
            meta: meta, includeBody: false, data: nil, range: range)

        response.headers.replaceOrAdd(name: .contentLength, value: String(length))
        addVersionHeaders(to: response, meta: meta)
        if let tagCount = meta.tags?.count, tagCount > 0 {
            response.headers.add(name: "x-amz-tagging-count", value: String(tagCount))
        }

        let threadPool = req.application.threadPool
        response.body = Response.Body(
            managedAsyncStream: { writer in
                let snapshot = try await threadPool.runIfActive {
                    try ObjectFileHandler.openPayloadSnapshot(path: path)
                }
                let fd = snapshot.fd
                do {
                    guard
                        snapshot.meta.etag == expectedETag,
                        start + length <= snapshot.payloadSize
                    else {
                        throw S3Error(
                            status: .internalServerError, code: "InternalError",
                            message: "The object changed while the response was being prepared")
                    }

                    // A whole-object stream is verified as it goes; a mismatch at the end
                    // aborts the response so the client sees a failed transfer, not a wrong body.
                    var verifier = range == nil ? PayloadVerifier(meta: snapshot.meta, path: path) : nil
                    try await StreamingIOLoops.readWindowed(
                        threadPool: threadPool, fd: fd, offset: snapshot.payloadOffset + start,
                        length: length, chunkSize: Constants.streamingReadChunkSize
                    ) { chunk in
                        verifier?.update(chunk.readableBytesView)
                        try await writer.writeBuffer(chunk)
                    }
                    do {
                        try verifier?.verify()
                    } catch {
                        req.logger.error("\(error)")
                        throw error
                    }
                    _ = POSIXFile.close(fd)
                } catch is IOLoopError {
                    _ = POSIXFile.close(fd)
                    throw S3Error(
                        status: .internalServerError, code: "InternalError",
                        message: "Object payload ended early")
                } catch {
                    _ = POSIXFile.close(fd)
                    throw error
                }
            }, count: length)

        return response
    }

    /// The flexible-checksum algorithm a CreateMultipartUpload pins for the whole upload: the
    /// lowercase S3 suffix (`crc32`/`crc32c`/`crc64nvme`/`sha1`/`sha256`), or nil when none is named
    /// or it's one we don't implement (e.g. `md5`). Accepts either the REST header or the SDK hint.
    static func requestedChecksumAlgorithm(_ req: Request) -> String? {
        guard
            let raw = req.headers.first(name: "x-amz-checksum-algorithm")
                ?? req.headers.first(name: "x-amz-sdk-checksum-algorithm")
        else { return nil }
        let algorithm = raw.lowercased()
        return TrailerChecksum(trailerHeaderName: "x-amz-checksum-\(algorithm)") != nil
            ? algorithm : nil
    }

    /// Adds the `x-amz-checksum-<algo>` (and `x-amz-checksum-type`) headers a PutObject /
    /// UploadPart / CompleteMultipartUpload response echoes back after storing a checksum.
    static func addChecksumHeaders(
        _ checksum: ObjectChecksum?, to headers: inout HTTPHeaders, includeType: Bool = true
    ) {
        guard let checksum else { return }
        headers.replaceOrAdd(name: checksum.headerName, value: checksum.value)
        if includeType {
            headers.replaceOrAdd(name: "x-amz-checksum-type", value: checksum.type.rawValue)
        }
    }

    /// Adds the stored checksum to a GET/HEAD response, but only when the client asked for it with
    /// `x-amz-checksum-mode: ENABLED` (S3 omits checksum headers otherwise).
    static func addChecksumHeadersIfRequested(req: Request, meta: ObjectMeta, to response: Response) {
        guard req.headers.first(name: "x-amz-checksum-mode")?.uppercased() == "ENABLED",
            let checksum = meta.checksum
        else { return }
        response.headers.replaceOrAdd(name: checksum.headerName, value: checksum.value)
        response.headers.replaceOrAdd(name: "x-amz-checksum-type", value: checksum.type.rawValue)
    }

    static func buildObjectMetadataResponse(
        meta: ObjectMeta,
        status: HTTPStatus = .ok,
        includeBody: Bool = false,
        data: Data? = nil,
        range: ByteRange? = nil
    ) -> Response {
        let body: Response.Body
        if includeBody, let data = data {
            body = Response.Body(data: data)
        } else {
            body = Response.Body.empty
        }

        let responseStatus = range != nil ? .partialContent : status
        let response = Response(status: responseStatus, body: body)

        if let contentType = HTTPMediaType.from(string: meta.contentType) {
            response.headers.contentType = contentType
        }

        response.headers.add(name: "ETag", value: "\"\(meta.etag)\"")
        response.headers.add(name: "Last-Modified", value: meta.updatedAt.rfc1123String)
        response.headers.add(name: "Accept-Ranges", value: "bytes")

        for (key, value) in meta.metadata {
            response.headers.add(name: "x-amz-meta-\(key)", value: value)
        }
        for (name, value) in meta.httpHeaders ?? [:] {
            response.headers.replaceOrAdd(name: name, value: value)
        }
        if let replicationStatus = meta.replicationStatus {
            response.headers.add(name: "x-amz-replication-status", value: replicationStatus)
        }

        if let range = range {
            response.headers.add(
                name: "Content-Range", value: range.contentRange(fileSize: meta.size))
            response.headers.replaceOrAdd(name: .contentLength, value: String(range.length))
        } else if !includeBody {
            response.headers.replaceOrAdd(name: .contentLength, value: String(meta.size))
        }

        return response
    }

    /// The standard HTTP headers S3 stores with an object (`PutObject`, `CreateMultipartUpload`,
    /// `CopyObject` with `REPLACE`) and replays on every GET/HEAD. Dropping them turned a
    /// `Content-Encoding: gzip` upload into undecodable bytes on download.
    static let storedObjectHeaderNames = [
        "cache-control", "content-disposition", "content-encoding", "content-language", "expires",
    ]

    static func storedObjectHeaders(from headers: HTTPHeaders) -> [String: String]? {
        var stored: [String: String] = [:]
        for name in storedObjectHeaderNames {
            guard var value = headers.first(name: name) else { continue }
            if name == "content-encoding" {
                // `aws-chunked` is the transfer framing of a trailer-checksum upload, not a
                // property of the object: S3 stores the remaining encodings and omits the header
                // when that is all there was. Replaying it makes browsers fail to decode GETs.
                guard let remaining = contentEncodingWithoutChunking(value) else { continue }
                value = remaining
            }
            stored[name] = value
        }
        return stored.isEmpty ? nil : stored
    }

    /// `Content-Encoding` minus the `aws-chunked` token; nil when nothing else was named.
    static func contentEncodingWithoutChunking(_ value: String) -> String? {
        let encodings = value.split(separator: ",")
            .map { $0.trimmingCharacters(in: .whitespaces) }
            .filter { !$0.isEmpty && $0.lowercased() != "aws-chunked" }
        return encodings.isEmpty ? nil : encodings.joined(separator: ", ")
    }

    /// GET's `response-*` query overrides (`response-content-disposition` on a presigned
    /// download link, for example). Only honoured on signed requests, as on S3.
    static func applyResponseHeaderOverrides(req: Request, to response: Response) {
        let overrides = [
            ("response-content-type", "content-type"),
            ("response-content-language", "content-language"),
            ("response-expires", "expires"),
            ("response-cache-control", "cache-control"),
            ("response-content-disposition", "content-disposition"),
            ("response-content-encoding", "content-encoding"),
        ]
        for (parameter, header) in overrides {
            if let value = req.query[String.self, at: parameter] {
                response.headers.replaceOrAdd(name: header, value: value)
            }
        }
    }

    /// `partNumber` on GET/HEAD selects one part of a multipart object, served as the byte range
    /// that part occupies plus `x-amz-mp-parts-count` - what parallel downloaders (AWS CRT,
    /// Java TransferManager, Mountpoint) use to reassemble an object part by part. A single-part
    /// object is part 1 of 1. Out of range is `416 InvalidPartNumber`; together with `Range` it
    /// is `400 InvalidRequest`. A nil range with a non-nil result means "the whole, empty object".
    static func partSelection(req: Request, meta: ObjectMeta) throws -> (
        range: ByteRange?, partsCount: Int
    )? {
        guard let raw = req.query[String.self, at: "partNumber"] else { return nil }
        guard let partNumber = Int(raw), partNumber >= 1, partNumber <= 10_000 else {
            throw S3Error(
                status: .badRequest, code: "InvalidArgument",
                message: "Part number must be an integer between 1 and 10000, inclusive",
                requestId: req.id)
        }
        guard req.headers.first(name: .range) == nil else {
            throw S3Error(
                status: .badRequest, code: "InvalidRequest",
                message: "Cannot specify both Range header and partNumber query parameter",
                requestId: req.id)
        }
        let sizes = (meta.parts?.map(\.size)).flatMap { $0.isEmpty ? nil : $0 } ?? [meta.size]
        guard partNumber <= sizes.count else {
            throw S3Error(
                status: .rangeNotSatisfiable, code: "InvalidPartNumber",
                message: "The requested partnumber is not satisfiable", requestId: req.id)
        }
        let start = sizes.prefix(partNumber - 1).reduce(0, +)
        let length = sizes[partNumber - 1]
        guard length > 0 else { return (nil, sizes.count) }
        return (ByteRange(start: start, end: start + length - 1), sizes.count)
    }

    static let partsCountHeader = "x-amz-mp-parts-count"

    /// Client-supplied page limits (`max-keys`, `max-parts`, `max-uploads`). A negative value
    /// is `InvalidArgument`, anything above S3's page maximum is capped to 1000. They feed
    /// `Array.prefix`, which traps on a negative count - unchecked, `?max-keys=-1` took the
    /// whole process down.
    static func listLimit(from req: Request, name: String) throws -> Int {
        let raw = req.query[Int.self, at: name] ?? 1000
        guard raw >= 0 else {
            throw S3Error(
                status: .badRequest, code: "InvalidArgument",
                message: "Argument \(name) must be an integer between 0 and 2147483647",
                requestId: req.id)
        }
        return Swift.min(raw, 1000)
    }

    static func parseListObjectsParams(from req: Request, bucketName: String) throws -> ListObjectsParams {
        let prefix = req.query[String.self, at: "prefix"] ?? ""
        let delimiter = req.query[String.self, at: "delimiter"]
        let maxKeys = try listLimit(from: req, name: "max-keys")
        let listType = req.query[String.self, at: "list-type"]
        let isV2 = listType == "2"
        let startAfter = req.query[String.self, at: "start-after"]
        let continuationToken = req.query[String.self, at: "continuation-token"]
        // S3 ignores `start-after` once a `continuation-token` is present; paginators resend
        // the original `start-after` on every page, so the old precedence restarted at page 1.
        let marker = isV2 ? (continuationToken ?? startAfter) : req.query[String.self, at: "marker"]

        let encodingType = req.query[String.self, at: "encoding-type"]
        if let encodingType, encodingType.lowercased() != "url" {
            throw S3Error(
                status: .badRequest, code: "InvalidArgument",
                message: "Invalid Encoding Method specified in Request", requestId: req.id)
        }

        return ListObjectsParams(
            bucketName: bucketName,
            prefix: prefix,
            delimiter: delimiter,
            maxKeys: maxKeys,
            marker: marker,
            isV2: isV2,
            startAfter: startAfter,
            continuationToken: continuationToken,
            urlEncodeKeys: encodingType != nil,
            fetchOwner: req.query[String.self, at: "fetch-owner"]?.lowercased() == "true"
        )
    }

    /// `encoding-type=url` percent-encodes a value the way S3 does: everything but RFC 3986
    /// unreserved characters and `/`, so keys with characters XML 1.0 cannot carry stay listable.
    static func urlEncodeListingValue(_ value: String) -> String {
        var allowed = CharacterSet.alphanumerics
        allowed.insert(charactersIn: "-_.~/")
        return value.addingPercentEncoding(withAllowedCharacters: allowed) ?? value
    }

    /// The bucket owner for listing responses, or nil when the bucket or its user is gone.
    static func bucketOwner(app: Application, bucketName: String) async -> OwnerEntry? {
        guard let bucket = try? await Bucket.find(app: app, name: bucketName),
            let user = try? await User.find(app: app, id: bucket.userId)
        else { return nil }
        return OwnerEntry(id: user.id.uuidString, displayName: user.username)
    }

    static func buildObjectEntries(
        from objects: [ObjectMeta], owner: OwnerEntry? = nil, urlEncodeKeys: Bool = false
    ) -> [ObjectEntry] {
        return objects.map { meta in
            ObjectEntry(
                key: urlEncodeKeys ? urlEncodeListingValue(meta.key) : meta.key,
                lastModified: meta.updatedAt.iso8601String,
                etag: "\"\(meta.etag)\"",
                size: meta.size,
                storageClass: "STANDARD",
                owner: owner
            )
        }
    }

    static func buildCommonPrefixEntries(
        from prefixes: [String], urlEncodeKeys: Bool = false
    ) -> [CommonPrefix] {
        prefixes.map { CommonPrefix(prefix: urlEncodeKeys ? urlEncodeListingValue($0) : $0) }
    }

    static func buildListObjectsResponse(
        params: ListObjectsParams,
        objects: [ObjectMeta],
        commonPrefixes: [String],
        isTruncated: Bool,
        nextMarker: String?,
        owner: OwnerEntry? = nil
    ) throws -> Data {
        let encoder = XMLEncoder()
        encoder.outputFormatting = .prettyPrinted

        let encode: (String?) -> String? = { value in
            value.map { params.urlEncodeKeys ? urlEncodeListingValue($0) : $0 }
        }
        let objectEntries = buildObjectEntries(
            from: objects, owner: owner, urlEncodeKeys: params.urlEncodeKeys)
        let commonPrefixEntries = buildCommonPrefixEntries(
            from: commonPrefixes, urlEncodeKeys: params.urlEncodeKeys)
        let encodingType = params.urlEncodeKeys ? "url" : nil

        if params.isV2 {
            let result = ListBucketResultV2(
                name: params.bucketName,
                prefix: encode(params.prefix) ?? "",
                startAfter: encode(params.startAfter),
                continuationToken: params.continuationToken,
                nextContinuationToken: isTruncated ? (nextMarker ?? "") : nil,
                keyCount: objectEntries.count + commonPrefixEntries.count,
                maxKeys: params.maxKeys,
                delimiter: encode(params.delimiter),
                encodingType: encodingType,
                isTruncated: isTruncated,
                contents: objectEntries,
                commonPrefixes: commonPrefixEntries
            )
            return try encoder.encode(
                result, withRootKey: "ListBucketResult",
                rootAttributes: ["xmlns": "http://s3.amazonaws.com/doc/2006-03-01/"])
        } else {
            let result = ListBucketResult(
                name: params.bucketName,
                prefix: encode(params.prefix) ?? "",
                marker: encode(params.marker),
                nextMarker: isTruncated ? encode(nextMarker) : nil,
                maxKeys: params.maxKeys,
                delimiter: encode(params.delimiter),
                encodingType: encodingType,
                isTruncated: isTruncated,
                contents: objectEntries,
                commonPrefixes: commonPrefixEntries
            )
            return try encoder.encode(
                result, withRootKey: "ListBucketResult",
                rootAttributes: ["xmlns": "http://s3.amazonaws.com/doc/2006-03-01/"])
        }
    }

    /// Parses the x-amz-copy-source header
    /// Format: /source-bucket/source-key or source-bucket/source-key, optionally
    /// suffixed with ?versionId=xxx to copy from a specific source object version.
    static func parseCopySource(from req: Request) throws -> CopySource? {
        guard let copySourceHeader = req.headers.first(name: "x-amz-copy-source") else {
            return nil
        }

        // Split off the query string before percent-decoding: a literal "?" only ever
        // appears as the query separator, since a "?" that's part of the key itself
        // would already be percent-encoded as %3F by a well-behaved client.
        let rawPath: Substring
        let rawQuery: Substring?
        if let queryIndex = copySourceHeader.firstIndex(of: "?") {
            rawPath = copySourceHeader[..<queryIndex]
            rawQuery = copySourceHeader[copySourceHeader.index(after: queryIndex)...]
        } else {
            rawPath = Substring(copySourceHeader)
            rawQuery = nil
        }

        // URL decode the header value
        guard let decoded = String(rawPath).removingPercentEncoding else {
            throw S3Error(
                status: .badRequest,
                code: "InvalidArgument",
                message: "Invalid copy source format",
                requestId: req.id
            )
        }

        // Remove leading slash if present
        let normalized = decoded.hasPrefix("/") ? String(decoded.dropFirst()) : decoded

        // Split into bucket and key
        guard let slashIndex = normalized.firstIndex(of: "/") else {
            throw S3Error(
                status: .badRequest,
                code: "InvalidArgument",
                message: "Copy source must be in format: /source-bucket/source-key",
                requestId: req.id
            )
        }

        let bucketName = String(normalized[..<slashIndex])
        let key = String(normalized[normalized.index(after: slashIndex)...])

        guard !bucketName.isEmpty && !key.isEmpty else {
            throw S3Error(
                status: .badRequest,
                code: "InvalidArgument",
                message: "Copy source bucket and key cannot be empty",
                requestId: req.id
            )
        }

        var versionId: String? = nil
        if let rawQuery = rawQuery {
            for param in rawQuery.split(separator: "&") {
                guard let eqIndex = param.firstIndex(of: "=") else { continue }
                let paramKey = param[..<eqIndex]
                guard paramKey == "versionId" else { continue }
                let rawValue = String(param[param.index(after: eqIndex)...])
                versionId = rawValue.removingPercentEncoding ?? rawValue
            }
        }

        return CopySource(bucketName: bucketName, key: key, versionId: versionId)
    }

    /// Validates conditional copy headers against source object metadata - the copy-source
    /// variants of the GetObject conditions, with the same evaluation rules (see
    /// `evaluateReadConditions`), except that every failure is `412 PreconditionFailed`.
    static func validateCopyConditions(req: Request, sourceMeta: ObjectMeta) throws {
        switch evaluateReadConditions(
            headers: req.headers, meta: sourceMeta, headerPrefix: "x-amz-copy-source-")
        {
        case .proceed:
            return
        case .preconditionFailed, .notModified:
            throw S3Error(
                status: .preconditionFailed, code: "PreconditionFailed",
                message: "At least one of the pre-conditions you specified did not hold",
                requestId: req.id)
        }
    }

    enum ReadConditionOutcome {
        case proceed
        case preconditionFailed
        case notModified
    }

    /// Evaluates `If-Match`/`If-None-Match`/`If-Modified-Since`/`If-Unmodified-Since` (or their
    /// `x-amz-copy-source-` prefixed forms) the way the GetObject API reference specifies:
    /// `If-Match` true overrides a false `If-Unmodified-Since` (200), and `If-None-Match` false
    /// (ETag matches) yields 304 even when `If-Modified-Since` is true. Dates are compared at
    /// whole-second precision: `Last-Modified` is served truncated to seconds, so a client
    /// echoing it back must get 304, not a spurious miss on the sub-second remainder.
    static func evaluateReadConditions(
        headers: HTTPHeaders, meta: ObjectMeta, headerPrefix: String = ""
    ) -> ReadConditionOutcome {
        let modifiedSeconds = meta.updatedAt.timeIntervalSince1970.rounded(.down)
        func date(_ name: String) -> Date? {
            headers.first(name: headerPrefix + name).flatMap(Date.fromHTTPDateString)
        }

        if let ifMatch = headers.first(name: headerPrefix + "If-Match") {
            if !matchesETag(ifMatch, etag: meta.etag) { return .preconditionFailed }
        } else if let since = date("If-Unmodified-Since"),
            modifiedSeconds > since.timeIntervalSince1970
        {
            return .preconditionFailed
        }

        if let ifNoneMatch = headers.first(name: headerPrefix + "If-None-Match") {
            if matchesETag(ifNoneMatch, etag: meta.etag) { return .notModified }
        } else if let since = date("If-Modified-Since"),
            modifiedSeconds <= since.timeIntervalSince1970
        {
            return .notModified
        }

        return .proceed
    }

    /// Determines whether to replace or copy metadata
    /// Returns true if metadata should be replaced, false if copied from source
    static func shouldReplaceMetadata(req: Request) -> Bool {
        guard let directive = req.headers.first(name: "x-amz-metadata-directive") else {
            return false  // Default is COPY
        }
        return directive.uppercased() == "REPLACE"
    }

    /// Checks if the provided ETag matches the object's ETag.
    /// Handles quoted, unquoted, entity-encoded, and wildcard (*) forms.
    private static func matchesETag(_ headerValue: String, etag: String) -> Bool {
        let trimmed = headerValue.trimmingCharacters(in: .whitespaces)
        if trimmed == "*" { return true }
        return normalizeETag(trimmed) == normalizeETag(etag)
    }

    /// Validates conditional request headers against object metadata for reads - throws
    /// `412 PreconditionFailed` or `304 Not Modified`, see `evaluateReadConditions`.
    static func validateConditionalHeaders(req: Request, meta: ObjectMeta) throws {
        switch evaluateReadConditions(headers: req.headers, meta: meta) {
        case .proceed:
            return
        case .preconditionFailed:
            throw S3Error(
                status: .preconditionFailed, code: "PreconditionFailed",
                message: "At least one of the pre-conditions you specified did not hold",
                requestId: req.id)
        case .notModified:
            throw S3Error(
                status: .notModified, code: "NotModified", message: "Not Modified",
                requestId: req.id)
        }
    }

    /// Validates conditional write headers (`If-Match`/`If-None-Match`) for PutObject, against
    /// the *current* object if one exists (nil if it doesn't). Unlike the GET-side
    /// `validateConditionalHeaders`, a failed precondition is always `412 PreconditionFailed`
    /// here - `304 Not Modified` only makes sense for a read, never a write.
    static func validateConditionalPutHeaders(req: Request, existingMeta: ObjectMeta?) throws {
        if let ifMatch = req.headers.first(name: "If-Match") {
            guard let meta = existingMeta, Self.matchesETag(ifMatch, etag: meta.etag) else {
                throw S3Error(
                    status: .preconditionFailed,
                    code: "PreconditionFailed",
                    message: "At least one of the pre-conditions you specified did not hold",
                    requestId: req.id
                )
            }
        }

        if let ifNoneMatch = req.headers.first(name: "If-None-Match") {
            if let meta = existingMeta, Self.matchesETag(ifNoneMatch, etag: meta.etag) {
                throw S3Error(
                    status: .preconditionFailed,
                    code: "PreconditionFailed",
                    message: "At least one of the pre-conditions you specified did not hold",
                    requestId: req.id
                )
            }
        }
    }

    /// Validates the Content-MD5 header (if present) against the digest that was computed
    /// while the body streamed in. Throws BadDigest on mismatch.
    static func validateContentMD5(req: Request, spooled: SpooledBody) throws {
        guard let contentMD5 = req.headers.first(name: "Content-MD5") else {
            return
        }

        if contentMD5 != spooled.md5Base64 {
            throw S3Error(
                status: .badRequest,
                code: "BadDigest",
                message: "The Content-MD5 you specified did not match what we received.",
                requestId: req.id
            )
        }
    }

    /// Handles GET ?location. Matches S3's `us-east-1` quirk: that region reports an
    /// *empty* `LocationConstraint` element (a bucket's `LocationConstraint` is null/absent
    /// specifically when it's in us-east-1 - verified against the GetBucketLocation API
    /// reference); every other configured region reports its name as element text.
    static func handleLocationQuery(req: Request) -> Response {
        let region = AlarikRegion.resolve()
        let content = region == AlarikRegion.default ? "" : region
        let xml = """
            <?xml version="1.0" encoding="UTF-8"?>
            <LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">\(content)</LocationConstraint>
            """
        return buildXMLResponse(data: Data(xml.utf8))
    }

    /// Handles GET ?policy - returns the bucket's policy as raw JSON, matching S3
    /// (GetBucketPolicy is the one bucket subresource that responds with JSON, not XML)
    static func handlePolicyQuery(bucket: Bucket?, requestId: String) throws -> Response {
        guard let rawPolicy = bucket?.policy else {
            throw S3Error(
                status: .notFound, code: "NoSuchBucketPolicy",
                message: "The specified bucket does not have a bucket policy.",
                requestId: requestId)
        }

        let response = Response(status: .ok, body: .init(string: rawPolicy))
        response.headers.contentType = .json
        return response
    }

    /// Parses a raw query string into the set of parameter NAMES it contains (lowercased,
    /// values discarded) - e.g. "prefix=uploads/x&tagging" yields {"prefix", "tagging"}. S3
    /// subresource dispatch (here and throughout the controller) must key off exactly this:
    /// whether a specific parameter name is present, never whether some unrelated parameter's
    /// *value* happens to contain that word - a client-supplied `?prefix=uploads/2024/photo.jpg`
    /// must never be mistaken for the `?uploads` subresource flag, and a plain
    /// `?response-content-disposition=...tagging-report.csv` must never be mistaken for
    /// `?tagging`. A raw split (no percent-decoding) is enough: every name this codebase ever
    /// checks for is a fixed ASCII keyword that's never itself percent-encoded by a real client.
    static func queryParameterNames(from query: String) -> Set<String> {
        guard !query.isEmpty else { return [] }
        return Set(
            query.split(separator: "&").map { pair in
                String(pair.split(separator: "=", maxSplits: 1)[0]).lowercased()
            })
    }

    static func shouldHandleSubresource(query: String) -> Bool {
        let names = queryParameterNames(from: query)
        return names.contains("location")
            || names.contains("policy")
            || names.contains("versioning")
            || names.contains("versions")
            || names.contains("publicaccessblock")
            || names.contains("tagging")
            || names.contains("lifecycle")
            || names.contains("cors")
            || names.contains("notification")
            || names.contains("replication")
    }

    /// Every S3 subresource name, implemented or not. A handler passes the names it answers for
    /// its own method; any other name in this set is declined before the handler falls through to
    /// its base operation - `DELETE /bucket?website` once deleted the bucket, and a name
    /// implemented only for another method (`DELETE /bucket?versioning`) would do the same.
    /// Explicit rather than "reject every unknown query parameter", because ordinary requests
    /// carry versionId/partNumber/prefix/response-* parameters.
    static let knownSubresources: Set<String> = [
        "accelerate", "acl", "analytics", "attributes", "cors", "delete", "encryption",
        "intelligent-tiering", "inventory", "legal-hold", "lifecycle", "location", "logging",
        "metrics", "notification", "object-lock", "ownershipcontrols", "policy", "policystatus",
        "publicaccessblock", "replication", "requestpayment", "restore", "retention", "select",
        "tagging", "torrent", "uploads", "versioning", "versions", "website",
    ]

    /// Declines a request naming a known subresource outside `implemented` - the subresources the
    /// calling handler answers for its method - with `501 NotImplemented`. Authenticates first, so
    /// the answer can't be used to probe a bucket without credentials - the same order as the
    /// existing `?notification` and `?replication` declines.
    static func rejectUnsupportedSubresource(
        req: Request, bucketName: String, implemented: Set<String>
    ) async throws {
        let names = queryParameterNames(from: req.url.query ?? "")
        guard
            let name = names.first(where: {
                knownSubresources.contains($0) && !implemented.contains($0)
            })
        else { return }
        _ = try await authenticateWithCache(req: req, bucketName: bucketName)
        throw S3Error(
            status: .notImplemented, code: "NotImplemented",
            message: "The '?\(name)' subresource is not supported by this server.",
            requestId: req.id)
    }

    static func handleSubresourceQuery(query: String, req: Request, bucket: Bucket?) async throws
        -> Response?
    {
        let names = queryParameterNames(from: query)

        if names.contains("location") {
            return handleLocationQuery(req: req)
        }

        if names.contains("publicaccessblock") {
            return try handlePublicAccessBlockGet(bucket: bucket, requestId: req.id)
        }

        if names.contains("tagging") {
            return try handleBucketTaggingGet(bucket: bucket, requestId: req.id)
        }

        if names.contains("lifecycle") {
            return try handleLifecycleGet(bucket: bucket, requestId: req.id)
        }

        if names.contains("cors") {
            return try handleCORSGet(bucket: bucket, requestId: req.id)
        }

        if names.contains("notification") {
            return handleNotificationGet(bucket: bucket)
        }

        if names.contains("replication") {
            return try handleReplicationGet(bucket: bucket, requestId: req.id)
        }

        if names.contains("policy") {
            return try handlePolicyQuery(bucket: bucket, requestId: req.id)
        }

        // Handle versioning configuration (GET only - PUT handled in controller)
        if names.contains("versioning") {
            return handleVersioningGet(bucket: bucket)
        }

        // Note: ?versions is handled in the controller for list versions

        return nil
    }

    /// Handles GET ?notification on a bucket. Unlike ?lifecycle/?tagging, S3 returns an
    /// empty `<NotificationConfiguration/>` (200) rather than a 404 when none is set (verified
    /// against the GetBucketNotificationConfiguration API reference).
    static func handleNotificationGet(bucket: Bucket?) -> Response {
        let config = bucket?.notificationConfig ?? .empty
        return buildXMLResponse(data: Data(config.toXML().utf8))
    }

    /// Handles GET ?replication on a bucket. Matches S3: a 404
    /// ReplicationConfigurationNotFoundError if none has ever been set (verified against the
    /// GetBucketReplication API reference - unlike ?notification, which returns an empty 200).
    static func handleReplicationGet(bucket: Bucket?, requestId: String) throws -> Response {
        guard let config = bucket?.replicationConfig else {
            throw S3Error(
                status: .notFound, code: "ReplicationConfigurationNotFoundError",
                message: "The replication configuration was not found.", requestId: requestId)
        }
        return buildXMLResponse(data: Data(config.toXML().utf8))
    }

    /// Handles GET ?lifecycle on a bucket. Matches S3: a 404 NoSuchLifecycleConfiguration
    /// if none has ever been set (verified against the GetBucketLifecycleConfiguration API
    /// reference).
    static func handleLifecycleGet(bucket: Bucket?, requestId: String) throws -> Response {
        guard let rules = bucket?.lifecycleRules else {
            throw S3Error(
                status: .notFound, code: "NoSuchLifecycleConfiguration",
                message: "The lifecycle configuration does not exist.", requestId: requestId)
        }
        return buildXMLResponse(
            data: Data(LifecycleConfiguration(rules: rules).toXML().utf8))
    }

    /// Handles GET ?cors. Matches S3: a 404 NoSuchCORSConfiguration when none has been set
    /// (verified against the GetBucketCors API reference).
    static func handleCORSGet(bucket: Bucket?, requestId: String) throws -> Response {
        guard let rules = bucket?.corsRules else {
            throw S3Error(
                status: .notFound, code: "NoSuchCORSConfiguration",
                message: "The CORS configuration does not exist", requestId: requestId)
        }
        return buildXMLResponse(data: Data(CORSConfiguration(rules: rules).toXML().utf8))
    }

    /// Handles GET ?tagging on a bucket. Matches S3: a 404 NoSuchTagSet if no tag set has
    /// ever been configured (verified against the GetBucketTagging API reference) - unlike
    /// object tagging, which always returns 200 with a possibly-empty TagSet.
    static func handleBucketTaggingGet(bucket: Bucket?, requestId: String) throws -> Response {
        guard let tags = bucket?.tags else {
            throw S3Error(
                status: .notFound, code: "NoSuchTagSet",
                message: "There is no tag set associated with the bucket.",
                requestId: requestId)
        }
        return buildXMLResponse(data: Data(Tagging(tags: tags).toXML().utf8))
    }

    /// Handles GET ?publicAccessBlock - returns the bucket's Public Access Block configuration.
    /// Matches S3: a 404 NoSuchPublicAccessBlockConfiguration if none has ever been set,
    /// same shape as GetBucketPolicy's NoSuchBucketPolicy.
    static func handlePublicAccessBlockGet(bucket: Bucket?, requestId: String) throws -> Response
    {
        guard let bucket = bucket,
            bucket.blockPublicAcls || bucket.ignorePublicAcls || bucket.blockPublicPolicy
                || bucket.restrictPublicBuckets
        else {
            throw S3Error(
                status: .notFound, code: "NoSuchPublicAccessBlockConfiguration",
                message: "The public access block configuration was not found.",
                requestId: requestId)
        }
        return buildXMLResponse(data: Data(bucket.publicAccessBlock.toXML().utf8))
    }

    /// Handles GET ?versioning - returns bucket versioning configuration
    static func handleVersioningGet(bucket: Bucket?) -> Response {
        let status = bucket?.versioningStatus ?? VersioningStatus.disabled.rawValue

        // S3 returns empty VersioningConfiguration for buckets that have never had versioning enabled
        let statusElement: String
        if status == VersioningStatus.disabled.rawValue {
            statusElement = ""
        } else {
            statusElement = "<Status>\(status)</Status>"
        }

        let xml =
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\(statusElement)</VersioningConfiguration>"
        return buildXMLResponse(data: Data(xml.utf8))
    }

    /// Builds the ListVersionsResult XML response
    static func buildListVersionsResponse(
        bucketName: String,
        prefix: String,
        delimiter: String?,
        keyMarker: String?,
        versionIdMarker: String?,
        maxKeys: Int,
        versions: [ObjectMeta],
        deleteMarkers: [ObjectMeta],
        commonPrefixes: [String],
        isTruncated: Bool,
        nextKeyMarker: String?,
        nextVersionIdMarker: String?
    ) throws -> Data {
        let encoder = XMLEncoder()
        encoder.outputFormatting = .prettyPrinted

        let versionEntries = versions.map { VersionEntry(from: $0) }
        let deleteMarkerEntries = deleteMarkers.map { DeleteMarkerEntry(from: $0) }
        let commonPrefixEntries = commonPrefixes.map { CommonPrefix(prefix: $0) }

        let result = ListVersionsResult(
            name: bucketName,
            prefix: prefix,
            delimiter: delimiter,
            keyMarker: keyMarker,
            versionIdMarker: versionIdMarker,
            nextKeyMarker: isTruncated ? nextKeyMarker : nil,
            nextVersionIdMarker: isTruncated ? nextVersionIdMarker : nil,
            maxKeys: maxKeys,
            isTruncated: isTruncated,
            versions: versionEntries,
            deleteMarkers: deleteMarkerEntries,
            commonPrefixes: commonPrefixEntries
        )

        return try encoder.encode(
            result, withRootKey: "ListVersionsResult",
            rootAttributes: ["xmlns": "http://s3.amazonaws.com/doc/2006-03-01/"])
    }

    /// Adds version headers to a response
    static func addVersionHeaders(to response: Response, meta: ObjectMeta) {
        if let versionId = meta.versionId {
            response.headers.add(name: "x-amz-version-id", value: versionId)
        }
        if meta.isDeleteMarker {
            response.headers.add(name: "x-amz-delete-marker", value: "true")
        }
    }

    /// Builds object metadata response with version headers
    static func buildVersionedObjectMetadataResponse(
        meta: ObjectMeta,
        status: HTTPStatus = .ok,
        includeBody: Bool = false,
        data: Data? = nil,
        range: ByteRange? = nil
    ) -> Response {
        let response = buildObjectMetadataResponse(
            meta: meta,
            status: status,
            includeBody: includeBody,
            data: data,
            range: range
        )

        addVersionHeaders(to: response, meta: meta)

        // x-amz-tagging-count - only present when the object actually has tags (verified
        // against the GetObject API reference)
        if let tagCount = meta.tags?.count, tagCount > 0 {
            response.headers.add(name: "x-amz-tagging-count", value: String(tagCount))
        }

        return response
    }

    static func authenticateWithCache(
        req: Request,
        bucketName: String
    ) async throws -> S3AuthInfo {
        let authInfo: S3AuthInfo = try await SigV4Validator.authenticateRequest(for: req)

        switch await AccessKeyBucketMapCache.shared.accessDecision(
            app: req.application, accessKey: authInfo.accessKey, bucket: bucketName)
        {
        case .found(true):
            return authInfo
        case .found(false), .absent:
            // Ownership was checked against the store and genuinely does not hold - a real
            // authorization failure, not an artifact of a cold cache.
            throw S3Error(status: .forbidden, code: "AccessDenied", message: "Access Denied")
        case .unavailable:
            throw bucketAccessUnavailable(requestId: req.id)
        }
    }

    /// The grant could not be determined at all (this node's metadata store was briefly
    /// unreadable - most often moments after a restart). Answering `AccessDenied` would tell
    /// the client its credentials are wrong, which is both false and final: S3 clients do not
    /// retry a 403. A 503 says what is actually true and is retried.
    private static func bucketAccessUnavailable(requestId: String) -> S3Error {
        S3Error(
            status: .serviceUnavailable, code: "ServiceUnavailable",
            message: "Could not verify access to this bucket right now - please retry.",
            requestId: requestId)
    }

    /// Authenticates the request if any credentials are present (header or query), exactly like
    /// `authenticateWithCache` - a malformed/expired signature always fails here and is never
    /// treated as anonymous. The bucket owner is always allowed. Everyone else - no credentials,
    /// or a valid key that does not own the bucket - is checked against the bucket policy, for
    /// actions in the small public-access whitelist (`S3PolicyAction`): `Principal: "*"` means
    /// every caller, so a public bucket must not be 200 anonymously but 403 for a signed
    /// request from another account's key. Returns nil when authorized anonymously via policy.
    static func authenticateOrAuthorizePublic(
        req: Request,
        bucketName: String,
        action: S3PolicyAction,
        key: String?
    ) async throws -> S3AuthInfo? {
        let hasCredentials =
            req.headers.first(name: "authorization") != nil
            || req.query[String.self, at: "X-Amz-Algorithm"] != nil

        guard hasCredentials else {
            try await authorizeViaBucketPolicy(req: req, bucketName: bucketName, action: action, key: key)
            return nil
        }

        let authInfo = try await SigV4Validator.authenticateRequest(for: req)
        switch await AccessKeyBucketMapCache.shared.accessDecision(
            app: req.application, accessKey: authInfo.accessKey, bucket: bucketName)
        {
        case .found(true):
            return authInfo
        case .found(false), .absent:
            try await authorizeViaBucketPolicy(req: req, bucketName: bucketName, action: action, key: key)
            return authInfo
        case .unavailable:
            throw bucketAccessUnavailable(requestId: req.id)
        }
    }

    /// Throws `AccessDenied` unless the bucket policy grants `action` to everyone.
    ///
    /// Both lookups go through the store-backed accessors, never the raw cache maps. A bucket
    /// this node hasn't cached yet is the normal state right after a restart, and answering
    /// from a cold cache gets BOTH directions wrong: a legitimately public bucket is refused
    /// (its policy simply isn't cached yet), while a bucket an admin explicitly restricted is
    /// served anonymously (its public-access-block isn't cached either). The second of those
    /// is a data exposure, so neither may be answered from cache alone.
    ///
    /// RestrictPublicBuckets blocks every non-owner regardless of what the policy says.
    private static func authorizeViaBucketPolicy(
        req: Request, bucketName: String, action: S3PolicyAction, key: String?
    ) async throws {
        if await BucketPolicyCache.shared.resolvedPublicAccessBlock(app: req.application, bucket: bucketName)?
            .restrictPublicBuckets == true
        {
            throw S3Error(status: .forbidden, code: "AccessDenied", message: "Access Denied")
        }

        guard
            let policy = await BucketPolicyCache.shared.resolvedPolicy(
                app: req.application, bucket: bucketName),
            policy.allowsAnonymous(action: action, bucketName: bucketName, key: key)
        else {
            throw S3Error(status: .forbidden, code: "AccessDenied", message: "Access Denied")
        }
    }

    static func authenticateWithDB(
        req: Request,
        authInfo: S3AuthInfo
    ) async throws -> AccessKey {
        guard
            let key = try await AccessKey.find(
                app: req.application, accessKey: authInfo.accessKey)
        else {
            throw S3Error(status: .forbidden, code: "AccessDenied", message: "Access Denied")
        }

        let validator = SigV4Validator(secretKey: key.secretKey)
        guard try validator.validate(request: req, authInfo: authInfo) else {
            throw S3Error(status: .forbidden, code: "AccessDenied", message: "Access Denied")
        }

        return key
    }

    static func parseAndAuthenticateWithDB(req: Request) async throws -> AccessKey {
        let authInfo = try S3AuthParser.parse(request: req)
        return try await authenticateWithDB(req: req, authInfo: authInfo)
    }

    /// Outcome of deleting a single object, used to build both the single-object
    /// DELETE response headers and the multi-object DeleteResult XML entries.
    struct ObjectDeleteOutcome: Codable {
        let versionId: String?
        let isDeleteMarker: Bool
    }

    /// Deletes a single object, honoring versionId (permanent delete of a specific version)
    /// and bucket versioning status (delete marker vs. permanent delete), matching S3 semantics.
    /// Deleting a key that doesn't exist is treated as success, like S3.
    /// `expectedETag` is set by a replicated or outbox-replayed delete and names the generation
    /// it removes: a key re-created since then is a different object and is left alone.
    static func deleteObject(
        bucketName: String,
        key: String,
        versionId: String?,
        versioningStatus: VersioningStatus,
        expectedETag: String? = nil
    ) throws -> ObjectDeleteOutcome {
        if let versionId = versionId {
            do {
                try ObjectFileHandler.deleteVersion(
                    bucketName: bucketName, key: key, versionId: versionId)
            } catch {
                // Version might not exist - S3 returns success anyway
            }
            return ObjectDeleteOutcome(versionId: versionId, isDeleteMarker: false)
        }

        if versioningStatus == .enabled {
            let deleteMarker = try ObjectFileHandler.createDeleteMarker(
                bucketName: bucketName, key: key)
            return ObjectDeleteOutcome(versionId: deleteMarker.versionId, isDeleteMarker: true)
        }

        if versioningStatus == .suspended {
            // Per S3's documented behavior, a DELETE with no version ID against a
            // suspended-versioning bucket only ever touches the "null" version - it's replaced
            // with a delete marker (also versioned "null"), while every other, genuinely-
            // versioned object created while versioning was enabled remains completely intact
            // and retrievable by its real version ID. This used to fall into the same
            // permanent-delete branch as truly non-versioned buckets, which hard-deleted every
            // historical version - a real, silent, irrecoverable data-loss divergence from S3.
            let deleteMarker = try ObjectFileHandler.createNullVersionDeleteMarker(
                bucketName: bucketName, key: key)
            return ObjectDeleteOutcome(versionId: deleteMarker.versionId, isDeleteMarker: true)
        }

        // Versioning has never been enabled for this bucket - genuinely permanent delete, and
        // (unlike the suspended case above) there's no version history to preserve: a bucket
        // that's never had versioning on can only ever have the one, current copy.
        let path = ObjectFileHandler.storagePath(for: bucketName, key: key)
        if FileManager.default.fileExists(atPath: path) {
            if let expectedETag,
                let current = try? ObjectFileHandler.read(from: path, loadData: false).0,
                current.etag != expectedETag
            {
                return ObjectDeleteOutcome(versionId: nil, isDeleteMarker: false)
            }
            try FileManager.default.removeItem(atPath: path)
            StorageStatsService.shared.noteChange(bucketName: bucketName)
            // Prune the now-empty folder so it doesn't linger as a phantom in the listing.
            ObjectFileHandler.pruneEmptyParentDirectories(forKey: key, bucketName: bucketName)
        }
        return ObjectDeleteOutcome(versionId: nil, isDeleteMarker: false)
    }

    /// Builds the DeleteResult XML response for a Multi-Object Delete request
    static func buildDeleteObjectsResponse(
        deleted: [DeletedEntry],
        errors: [DeleteErrorEntry]
    ) throws -> Data {
        let encoder = XMLEncoder()
        encoder.outputFormatting = .prettyPrinted

        let result = DeleteObjectsResult(deleted: deleted, errors: errors)
        return try encoder.encode(
            result, withRootKey: "DeleteResult",
            rootAttributes: ["xmlns": "http://s3.amazonaws.com/doc/2006-03-01/"])
    }

    /// Resolves and reads a copy-source object (CopyObject / UploadPartCopy), preferring
    /// versioned storage - either a specific versionId or the current latest version - and
    /// falling back to the legacy non-versioned path for objects written before the source
    /// bucket ever had versioning enabled.
    /// Throws NoSuchKey if the object doesn't exist, or if its latest version is a delete
    /// marker and no explicit versionId was requested (matching GetObject semantics).
    // MARK: – ETag utilities

    /// Computes the MD5-based S3 ETag for a data blob.
    static func computeETag(_ data: Data) -> String {
        Insecure.MD5.hash(data: data).hex
    }

    /// Wraps a bare ETag hex string in the AWS wire-format quotes (`"<hash>"`).
    static func quoteETag(_ etag: String) -> String {
        "\"\(etag)\""
    }

    /// Normalises an ETag value received from a client over the wire.
    /// Handles literal surrounding `"`, XML entity-encoded quotes (`&#34;`, `&quot;`),
    /// and leading/trailing whitespace.  Returns the bare lowercase hex string.
    static func normalizeETag(_ raw: String) -> String {
        raw
            .replacingOccurrences(of: "&#34;", with: "\"")
            .replacingOccurrences(of: "&quot;", with: "\"")
            .trimmingCharacters(in: .whitespaces)
            .replacingOccurrences(of: "\"", with: "")
    }

    // MARK: – Body collection

    /// Collects the request body as a `String`.
    static func collectBodyString(req: Request) async throws -> String {
        String(decoding: try await collectBodyData(req: req), as: UTF8.self)
    }

    /// Collects a small request body (subresource PUTs, multi-object delete, multipart
    /// completion) with the same aws-chunked handling the object spooler has: all three
    /// streaming forms are decoded (signed chunks verified, trailers consumed), and a plain body
    /// is checked against its declared payload hash. Returns empty `Data` for no body.
    static func collectBodyData(req: Request) async throws -> Data {
        let maxBodySize = req.application.routes.defaultMaxBodySize.value
        let buffer = try await req.body.collect(max: maxBodySize).get() ?? ByteBuffer()

        let declaredSha = req.headers.first(name: "x-amz-content-sha256")
        let isChunked =
            S3PayloadHash.isStreaming(declaredSha)
            || req.headers.first(name: "Content-Encoding")?.contains("aws-chunked") == true
        guard isChunked else {
            try verifyDeferredPayloadHash(req: req, bodyView: buffer.readableBytesView)
            return Data(buffer.readableBytesView)
        }

        // Signed chunk forms must verify every chunk against the SigV4 chain. Under a
        // `body: .stream` route the validator could not do this at auth time (the bytes had not
        // arrived), so this is where the deferred check lands.
        var signatureValidator: ChunkSignatureValidator? = nil
        if let declaredSha, S3PayloadHash.hasChunkSignatures(declaredSha) {
            guard req.headers.first(name: "authorization") != nil else {
                throw S3Error(
                    status: .forbidden, code: "AccessDenied", message: "Access Denied",
                    requestId: req.id)
            }
            let authInfo = try S3AuthParser.parse(request: req)
            signatureValidator = try await SigV4Validator.chunkSignatureValidator(for: authInfo)
        }
        let expectsTrailer = declaredSha.map(S3PayloadHash.hasTrailer) ?? false
        let decoder = StreamingChunkDecoder(
            signatureValidator: signatureValidator, expectsTrailer: expectsTrailer,
            trailerChecksum: expectsTrailer ? StreamingBodySpooler.trailerChecksum(from: req) : nil)
        var decoded = Data()
        try await decoder.feed(buffer) { decoded.append(contentsOf: $0) }
        try decoder.verifyComplete(
            declaredDecodedLength: req.headers.first(name: "x-amz-decoded-content-length")
                .flatMap(Int.init))
        return decoded
    }

    /// The deferred counterpart of the SigV4 validator's payload-hash check for routes
    /// registered with `body: .stream`: at auth time the body hadn't arrived, so the validator
    /// only proved the client *signed* the declared x-amz-content-sha256 - whoever collects
    /// the body must confirm the bytes match it. Mirrors the validator's conditions exactly
    /// (header auth only, skips UNSIGNED-PAYLOAD; streaming payloads are verified per-chunk
    /// elsewhere). On buffered routes this re-checks what the validator already verified.
    private static func verifyDeferredPayloadHash(req: Request, bodyView: ByteBufferView) throws {
        guard req.headers.first(name: "authorization") != nil,
            let declared = req.headers.first(name: "x-amz-content-sha256"),
            declared != S3PayloadHash.unsigned,
            !S3PayloadHash.isStreaming(declared)
        else { return }
        let computed = Crypto.SHA256.hash(data: bodyView).hexString()
        guard computed == declared.lowercased() else {
            throw S3Error(
                status: .badRequest, code: "InvalidDigest", message: "Payload hash mismatch",
                requestId: req.id)
        }
    }

    // MARK: – Multipart XML parsing

    /// Parses the `<CompleteMultipartUpload>` XML body and returns an ordered list of
    /// `(partNumber, etag)` pairs with normalised (bare hex, no quotes) ETags.
    static func parseCompleteMultipartBody(
        _ body: String, requestId: String
    ) throws -> [(partNumber: Int, etag: String)] {
        var parts: [(partNumber: Int, etag: String)] = []

        let partBlockRegex = try NSRegularExpression(
            pattern: #"<Part>(.*?)</Part>"#, options: [.dotMatchesLineSeparators])
        let partNumberRegex = try NSRegularExpression(
            pattern: #"<PartNumber>\s*(\d+)\s*</PartNumber>"#, options: [])
        // Capture everything between <ETag> and </ETag>; entity-decoding is done below.
        let etagRegex = try NSRegularExpression(
            pattern: #"<ETag>\s*([^<]+?)\s*</ETag>"#, options: [])

        let fullRange = NSRange(body.startIndex..., in: body)
        for block in partBlockRegex.matches(in: body, options: [], range: fullRange) {
            guard let blockRange = Range(block.range(at: 1), in: body) else { continue }
            let content = String(body[blockRange])
            let contentRange = NSRange(content.startIndex..., in: content)

            guard
                let pnMatch = partNumberRegex.firstMatch(
                    in: content, options: [], range: contentRange),
                let pnRange = Range(pnMatch.range(at: 1), in: content),
                let partNumber = Int(content[pnRange]),
                let etagMatch = etagRegex.firstMatch(
                    in: content, options: [], range: contentRange),
                let etagRange = Range(etagMatch.range(at: 1), in: content)
            else { continue }

            parts.append((partNumber: partNumber, etag: normalizeETag(String(content[etagRange]))))
        }

        if parts.isEmpty {
            throw S3Error(
                status: .badRequest, code: "MalformedXML",
                message: "The XML you provided was not well-formed.", requestId: requestId)
        }
        return parts
    }

    static func readVersionedObjectForCopy(
        bucketName: String,
        key: String,
        versionId: String?,
        loadData: Bool,
        range: (start: Int, end: Int)? = nil,
        requestId: String
    ) throws -> (meta: ObjectMeta, data: Data?) {
        let meta: ObjectMeta
        let data: Data?
        do {
            (meta, data) = try ObjectFileHandler.readVersion(
                bucketName: bucketName, key: key, versionId: versionId,
                loadData: loadData, range: range)
        } catch {
            // Fallback to non-versioned path for backwards compatibility
            let path = ObjectFileHandler.storagePath(for: bucketName, key: key)
            guard ObjectFileHandler.keyExists(for: bucketName, key: key, path: path) else {
                throw S3Error(
                    status: .notFound, code: "NoSuchKey",
                    message: "The specified key does not exist.", requestId: requestId)
            }
            (meta, data) = try ObjectFileHandler.read(from: path, loadData: loadData, range: range)
        }

        if meta.isDeleteMarker && versionId == nil {
            throw S3Error(
                status: .notFound, code: "NoSuchKey",
                message: "The specified key does not exist.", requestId: requestId)
        }

        return (meta, data)
    }

    /// Path-based counterpart of `readVersionedObjectForCopy` for streaming copies: resolves
    /// the source object to its on-disk file plus payload offset/size, so CopyObject and
    /// UploadPartCopy can window-copy the payload without ever buffering it. Same NoSuchKey
    /// semantics (missing key, or latest-is-delete-marker without an explicit versionId).
    static func resolveObjectForCopy(
        bucketName: String,
        key: String,
        versionId: String?,
        requestId: String
    ) throws -> (meta: ObjectMeta, path: String, payloadOffset: Int, payloadSize: Int) {
        var path = try? ObjectFileHandler.resolvePath(
            bucketName: bucketName, key: key, versionId: versionId)
        if path == nil, versionId == "null" {
            // The "null" version of a never-versioned key lives at the plain path
            let plainPath = ObjectFileHandler.storagePath(for: bucketName, key: key)
            if ObjectFileHandler.keyExists(for: bucketName, key: key, path: plainPath) {
                path = plainPath
            }
        }
        guard let path else {
            throw S3Error(
                status: .notFound, code: "NoSuchKey",
                message: "The specified key does not exist.", requestId: requestId)
        }
        let location = try ObjectFileHandler.payloadLocation(path: path)
        if location.meta.isDeleteMarker && versionId == nil {
            throw S3Error(
                status: .notFound, code: "NoSuchKey",
                message: "The specified key does not exist.", requestId: requestId)
        }
        return (location.meta, path, location.payloadOffset, location.payloadSize)
    }
}
