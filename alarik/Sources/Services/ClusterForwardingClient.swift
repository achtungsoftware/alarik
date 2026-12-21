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

import AsyncHTTPClient
import Foundation
import NIOCore
import NIOHTTP1
import Vapor

/// Client-request forwarding for the "any node can front any request" story:
/// `forward(req:candidates:)` re-issues an already-authenticated client request to a peer's
/// *same* S3 route. Distinct from `ClusterReplicationClient`, which speaks the separate
/// internal-only push/fetch/delete protocol used to actually copy object bytes between nodes -
/// this type only ever replays a client's own request verbatim to wherever it's responsible.
///
/// Uses raw `AsyncHTTPClient` (`app.http.client.shared`) rather than Vapor's `Client` wrapper -
/// Vapor's `ClientRequest`/`ClientResponse` only expose a fully-buffered `ByteBuffer?` body
/// (confirmed against the vendored Vapor source), which would defeat the bounded-memory
/// streaming every other object-IO path in this codebase deliberately maintains for
/// multi-gigabyte objects.
enum ClusterForwardingClient {
    /// Whole-request deadline for a single forwarded client request. Generous - large object
    /// transfers must have room to complete, not just connect.
    static let requestTimeout: TimeAmount = .minutes(10)

    /// Forwards `req` to `candidates` in preference order, returning the first success.
    /// Requests that carry a body (`PUT`/`POST` - object PUT, UploadPart, multipart
    /// create/complete) are only ever attempted once, against `candidates.first`: `req.body` is
    /// a single-consume stream, so a second attempt after a partial failure could not safely
    /// replay it. Bodiless requests (`GET`/`HEAD`/`DELETE`) fall back across every candidate in
    /// order - this is the entire read-side failure-tolerance story, no separate mechanism.
    static func forward(req: Request, candidates: [ClusterNodeInfo]) async throws -> Response {
        guard let config = req.application.storage[ClusterConfigurationKey.self] else {
            throw S3Error(
                status: .internalServerError, code: "InternalError",
                message: "This node is not part of a cluster.", requestId: req.id)
        }
        guard !candidates.isEmpty else {
            throw S3Error(
                status: .serviceUnavailable, code: "ServiceUnavailable",
                message: "No cluster peer is currently available for this object.",
                requestId: req.id)
        }

        let hasBody = req.method == .PUT || req.method == .POST
        let attemptCandidates = hasBody ? [candidates[0]] : candidates

        var lastError: any Error = S3Error(
            status: .serviceUnavailable, code: "ServiceUnavailable",
            message: "No cluster peer could serve this request.", requestId: req.id)
        for node in attemptCandidates {
            do {
                return try await forwardOnce(req: req, to: node, secret: config.secret, streamBody: hasBody)
            } catch {
                lastError = error
                continue
            }
        }
        throw lastError
    }

    private static func forwardOnce(
        req: Request, to node: ClusterNodeInfo, secret: String, streamBody: Bool
    ) async throws -> Response {
        var outbound = HTTPClientRequest(url: node.address + req.url.string)
        outbound.method = HTTPMethod(rawValue: req.method.rawValue)
        outbound.headers = req.headers
        // Deliberately keep the original `Host` header as-is (not the peer's) - the client's
        // SigV4 signature was computed over the canonical request it actually sent, `Host`
        // included, and re-authenticating on the receiving node (see `handleObjectPut` etc.,
        // which call `S3Service.authenticate...` before ever consulting `ObjectRoutingService`)
        // would fail signature verification if this changed to the peer's own host:port -
        // forwarding must replay the exact bytes the client signed, just to a different socket.
        //
        // `content-length` is a *signed* header for aws-sdk-go clients (rclone, and thus TrueNAS
        // cloud sync), so the peer must see the same value to reproduce the canonical request.
        // We capture it here and re-emit it by streaming the body with a *known* length below
        // (an unknown length switches to chunked Transfer-Encoding and drops `Content-Length`,
        // which broke signature verification on every forwarded-to node - see issue #22). It's
        // removed now only so AsyncHTTPClient re-adds a single canonical copy from the length.
        //
        // A bodiless request is the one case that cannot be replayed exactly: AsyncHTTPClient
        // never puts `Content-Length: 0` on a GET/HEAD/DELETE, whatever is set here. A client
        // that signed one (the AWS CRT client does, on DELETE) is still verified on the peer,
        // which reads the absent header as the 0 it has to be - `SigV4Validator
        // .impliedContentLength`.
        let signedContentLength = req.headers.first(name: .contentLength).flatMap(Int64.init)
        outbound.headers.remove(name: .contentLength)
        outbound.headers.replaceOrAdd(
            name: ClusterForwardAuthenticator.secretHeaderName, value: secret)
        outbound.headers.replaceOrAdd(
            name: ClusterForwardAuthenticator.forwardedHeaderName, value: "true")

        // Never hand `req.body` to AsyncHTTPClient directly: if the peer responds (with an
        // error, most often) before it needed the rest of the body, AsyncHTTPClient stops
        // reading its outbound stream early - abandoning `req.body`'s iteration mid-stream.
        // Vapor's own `Request.BodyStream` requires a terminal `.end`/`.error` write before it
        // can be deallocated (it asserts on this in `deinit`), and nothing else in the request
        // lifecycle supplies that once we've taken over reading the body ourselves. A bridging
        // task decouples the two: it drains `req.body` to actual completion independently of
        // whatever AsyncHTTPClient chooses to do with the stream it's given, so the terminal
        // signal always lands. `.unbounded` buffering only matters in that same rare
        // abandoned-early case - bounded by this one object's remaining bytes, and correctness
        // (no crash) matters far more here than that edge case's transient memory cost.
        if streamBody {
            let (bridged, continuation) = AsyncThrowingStream<ByteBuffer, any Error>.makeStream()
            let requestBody = req.body
            // Deliberately unstructured and never cancelled: it must keep draining
            // `requestBody` to actual completion on its own, even after this function
            // returns/throws, regardless of whether AsyncHTTPClient below ever finishes
            // reading `bridged` - see the comment above for why.
            Task {
                do {
                    for try await chunk in requestBody {
                        continuation.yield(chunk)
                    }
                    continuation.finish()
                } catch {
                    continuation.finish(throwing: error)
                }
            }
            // Known length preserves the signed `Content-Length` header (see above); fall back to
            // an unknown (chunked) length only when the client sent no `Content-Length` at all -
            // in which case it could not have signed one either.
            let length: HTTPClientRequest.Body.Length =
                signedContentLength.map { .known($0) } ?? .unknown
            outbound.body = .stream(bridged, length: length)
        }

        let client = req.application.http.client.shared
        let response: HTTPClientResponse
        do {
            response = try await client.execute(
                outbound, timeout: requestTimeout, logger: req.logger)
        } catch {
            throw S3Error(
                status: .badGateway, code: "InternalError",
                message: "Failed to reach cluster peer \(node.address): \(error)",
                requestId: req.id)
        }

        // `Response.Body(managedAsyncStream:)` without an explicit `count:` defaults to -1
        // (chunked/unknown length) - Vapor's response encoder then drops any `Content-Length`
        // header in favor of chunked transfer-encoding, even for a HEAD response with zero
        // actual body bytes. That silently breaks clients (botocore raises `KeyError:
        // 'ContentLength'` parsing a chunked HEAD response) - passing the peer's own declared
        // Content-Length through as `count` keeps the forwarded response byte-for-byte
        // equivalent to what the peer would have sent directly.
        let count = response.headers.first(name: .contentLength).flatMap(Int.init) ?? -1

        let vaporResponse = Response(
            status: HTTPResponseStatus(statusCode: Int(response.status.code)),
            headers: response.headers)
        vaporResponse.body = Response.Body(
            managedAsyncStream: { writer in
                for try await chunk in response.body {
                    try await writer.writeBuffer(chunk)
                }
            }, count: count)
        return vaporResponse
    }
}
