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
import NIO
import SotoCore
import SotoS3
import SotoSignerV4
import Testing
import Vapor

#if os(Linux)
import FoundationNetworking
#endif

@testable import Alarik

@Suite("Additional S3AuthParser+SigV4Validator Tests", .serialized)
struct AdditionalS3AuthTests {

    /// Produces a (fullDate, date) pair for "right now", in the `x-amz-date` wire format.
    /// Several tests below need a request that's fresh enough to pass `validate()`'s 15-minute
    /// skew check - a hardcoded historical date would eventually drift past that window as
    /// real time moves on, silently making the test pass for the wrong reason (skew rejection
    /// instead of whatever it's actually meant to exercise).
    private func currentAWSDateStrings() -> (fullDate: String, date: String) {
        let formatter = DateFormatter()
        formatter.dateFormat = "yyyyMMdd'T'HHmmss'Z'"
        formatter.timeZone = TimeZone(identifier: "UTC")
        let fullDate = formatter.string(from: Date())
        return (fullDate, String(fullDate.prefix(8)))
    }

    private func withApp(_ test: (Application) async throws -> Void) async throws {
        let app = try await Application.make(.testing)
        do {
            try StorageHelper.cleanStorage()
            defer { try? StorageHelper.cleanStorage() }
            try await configure(app)
            try await test(app)
        } catch {
            try? StorageHelper.cleanStorage()
            try await app.asyncShutdown()
            throw error
        }
        try await app.asyncShutdown()
    }

    @Test("Parse from header with security token")
    func testParseFromHeaderWithToken() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let fullDate = "20251129T120000Z"
            let date = "20251129"
            let accessKey = "AKIAIOSFODNN7EXAMPLE"
            let region = "us-east-1"
            let service = "s3"
            let token = "AQoDYXdzEJr1K...truncated"
            let signedHeadersStr = "host;x-amz-content-sha256;x-amz-date;x-amz-security-token"
            let signature = "abc123def456"
            let credential = "\(accessKey)/\(date)/\(region)/\(service)/aws4_request"
            let authHeader =
                "AWS4-HMAC-SHA256 Credential=\(credential), SignedHeaders=\(signedHeadersStr), Signature=\(signature)"

            let url = "https://examplebucket.s3.amazonaws.com/"
            let req = Request(application: app, method: .GET, url: URI(string: url), on: eventLoop)
            req.headers.add(name: "authorization", value: authHeader)
            req.headers.add(name: "x-amz-date", value: fullDate)
            req.headers.add(name: "x-amz-security-token", value: token)
            req.headers.add(
                name: "x-amz-content-sha256",
                value: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")

            let authInfo = try S3AuthParser.parse(request: req)

            #expect(authInfo.token == token)
            #expect(authInfo.signedHeaders.contains("x-amz-security-token"))
        }
    }

    @Test("Parse from header missing credential")
    func testParseFromHeaderMissingCredential() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let authHeader = "AWS4-HMAC-SHA256 SignedHeaders=host, Signature=abc123"

            let req = Request(application: app, method: .GET, url: URI(string: "/"), on: eventLoop)
            req.headers.add(name: "authorization", value: authHeader)

            #expect(throws: S3Error.self) {
                try S3AuthParser.parse(request: req)
            }
        }
    }

    @Test("Parse from header invalid credential format")
    func testParseFromHeaderInvalidCredentialFormat() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let authHeader =
                "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20251129/us-east-1, SignedHeaders=host, Signature=abc123"

            let req = Request(application: app, method: .GET, url: URI(string: "/"), on: eventLoop)
            req.headers.add(name: "authorization", value: authHeader)

            #expect(throws: S3Error.self) {
                try S3AuthParser.parse(request: req)
            }
        }
    }

    @Test("Parse from header empty authorization header")
    func testParseFromHeaderEmpty() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let req = Request(application: app, method: .GET, url: URI(string: "/"), on: eventLoop)
            req.headers.add(name: "authorization", value: "")

            #expect(throws: S3Error.self) {
                try S3AuthParser.parse(request: req)
            }
        }
    }

    @Test("Parse from query with security token")
    func testParseFromQueryWithToken() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let fullDate = "20251129T120000Z"
            let date = "20251129"
            let accessKey = "AKIAIOSFODNN7EXAMPLE"
            let region = "us-east-1"
            let service = "s3"
            let token = "AQoDYXdzEJr1K...truncated"
            let credential = "\(accessKey)/\(date)/\(region)/\(service)/aws4_request"
            let encodedCredential =
                credential.addingPercentEncoding(withAllowedCharacters: .urlQueryAllowed)
                ?? credential
            let encodedToken =
                token.addingPercentEncoding(withAllowedCharacters: .urlQueryAllowed) ?? token

            let url =
                "https://examplebucket.s3.amazonaws.com/test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=\(encodedCredential)&X-Amz-Date=\(fullDate)&X-Amz-Expires=3600&X-Amz-SignedHeaders=host&X-Amz-Signature=abc123&X-Amz-Security-Token=\(encodedToken)"

            let req = Request(application: app, method: .GET, url: URI(string: url), on: eventLoop)

            let authInfo = try S3AuthParser.parse(request: req)

            #expect(authInfo.token == token)
            #expect(authInfo.expires == 3600)
        }
    }

    @Test("Parse from query invalid expires too large")
    func testParseFromQueryInvalidExpiresTooLarge() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let fullDate = "20251129T120000Z"
            let date = "20251129"
            let accessKey = "AKIAIOSFODNN7EXAMPLE"
            let region = "us-east-1"
            let service = "s3"
            let credential = "\(accessKey)/\(date)/\(region)/\(service)/aws4_request"
            let encodedCredential =
                credential.addingPercentEncoding(withAllowedCharacters: .urlQueryAllowed)
                ?? credential

            let url =
                "https://examplebucket.s3.amazonaws.com/test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=\(encodedCredential)&X-Amz-Date=\(fullDate)&X-Amz-Expires=604801&X-Amz-SignedHeaders=host&X-Amz-Signature=abc123"

            let req = Request(application: app, method: .GET, url: URI(string: url), on: eventLoop)

            #expect(throws: S3Error.self) {
                try S3AuthParser.parse(request: req)
            }
        }
    }

    @Test("Parse from query missing algorithm")
    func testParseFromQueryMissingAlgorithm() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let url =
                "https://examplebucket.s3.amazonaws.com/test.txt?X-Amz-Credential=test&X-Amz-Date=20251129T120000Z&X-Amz-Expires=3600&X-Amz-SignedHeaders=host&X-Amz-Signature=abc123"

            let req = Request(application: app, method: .GET, url: URI(string: url), on: eventLoop)

            #expect(throws: S3Error.self) {
                try S3AuthParser.parse(request: req)
            }
        }
    }

    @Test("Parse from query missing signature")
    func testParseFromQueryMissingSignature() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let fullDate = "20251129T120000Z"
            let date = "20251129"
            let accessKey = "AKIAIOSFODNN7EXAMPLE"
            let region = "us-east-1"
            let service = "s3"
            let credential = "\(accessKey)/\(date)/\(region)/\(service)/aws4_request"
            let encodedCredential =
                credential.addingPercentEncoding(withAllowedCharacters: .urlQueryAllowed)
                ?? credential

            let url =
                "https://examplebucket.s3.amazonaws.com/test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=\(encodedCredential)&X-Amz-Date=\(fullDate)&X-Amz-Expires=3600&X-Amz-SignedHeaders=host"

            let req = Request(application: app, method: .GET, url: URI(string: url), on: eventLoop)

            #expect(throws: S3Error.self) {
                try S3AuthParser.parse(request: req)
            }
        }
    }

    @Test("Parse no authentication provided")
    func testParseNoAuthentication() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let req = Request(
                application: app, method: .GET, url: URI(string: "https://example.com/"),
                on: eventLoop)

            #expect(throws: S3Error.self) {
                try S3AuthParser.parse(request: req)
            }
        }
    }

    @Test("Validate missing host header")
    func testValidateMissingHost() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let fullDate = "20251129T222858Z"
            let date = "20251129"
            let accessKey = "AKIAIOSFODNN7EXAMPLE"
            let secretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
            let region = "us-east-1"
            let service = "s3"
            let signedHeadersStr = "x-amz-content-sha256;x-amz-date"
            let signature = "abc123"
            let credential = "\(accessKey)/\(date)/\(region)/\(service)/aws4_request"
            let authHeader =
                "AWS4-HMAC-SHA256 Credential=\(credential), SignedHeaders=\(signedHeadersStr), Signature=\(signature)"

            let url = "https://examplebucket.s3.amazonaws.com/"
            let req = Request(application: app, method: .GET, url: URI(string: url), on: eventLoop)
            req.headers.add(name: "authorization", value: authHeader)
            req.headers.add(name: "x-amz-date", value: fullDate)
            req.headers.add(
                name: "x-amz-content-sha256",
                value: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")

            let authInfo = try S3AuthParser.parse(request: req)
            let validator = SigV4Validator(secretKey: secretKey)

            #expect(throws: S3Error.self) {
                try validator.validate(request: req, authInfo: authInfo)
            }
        }
    }

    @Test("Validate missing x-amz-date header")
    func testValidateMissingAmzDate() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let fullDate = "20251129T222858Z"
            let date = "20251129"
            let accessKey = "AKIAIOSFODNN7EXAMPLE"
            let secretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
            let region = "us-east-1"
            let service = "s3"
            let signedHeadersStr = "host;x-amz-content-sha256"
            let signature = "abc123"
            let credential = "\(accessKey)/\(date)/\(region)/\(service)/aws4_request"
            let authHeader =
                "AWS4-HMAC-SHA256 Credential=\(credential), SignedHeaders=\(signedHeadersStr), Signature=\(signature)"

            let url = "https://examplebucket.s3.amazonaws.com/"
            let req = Request(application: app, method: .GET, url: URI(string: url), on: eventLoop)
            req.headers.add(name: "host", value: "examplebucket.s3.amazonaws.com")
            req.headers.add(name: "authorization", value: authHeader)
            req.headers.add(name: "x-amz-date", value: fullDate)
            req.headers.add(
                name: "x-amz-content-sha256",
                value: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")

            let authInfo = try S3AuthParser.parse(request: req)
            let validator = SigV4Validator(secretKey: secretKey)

            #expect(throws: S3Error.self) {
                try validator.validate(request: req, authInfo: authInfo)
            }
        }
    }

    @Test("Validate token present but not signed")
    func testValidateTokenNotSigned() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let fullDate = "20251129T222858Z"
            let date = "20251129"
            let accessKey = "AKIAIOSFODNN7EXAMPLE"
            let secretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
            let region = "us-east-1"
            let service = "s3"
            let token = "AQoDYXdzEJr1K...truncated"
            let signedHeadersStr = "host;x-amz-content-sha256;x-amz-date"
            let signature = "abc123"
            let credential = "\(accessKey)/\(date)/\(region)/\(service)/aws4_request"
            let authHeader =
                "AWS4-HMAC-SHA256 Credential=\(credential), SignedHeaders=\(signedHeadersStr), Signature=\(signature)"

            let url = "https://examplebucket.s3.amazonaws.com/"
            let req = Request(application: app, method: .GET, url: URI(string: url), on: eventLoop)
            req.headers.add(name: "host", value: "examplebucket.s3.amazonaws.com")
            req.headers.add(name: "authorization", value: authHeader)
            req.headers.add(name: "x-amz-date", value: fullDate)
            req.headers.add(name: "x-amz-security-token", value: token)
            req.headers.add(
                name: "x-amz-content-sha256",
                value: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")

            let authInfo = try S3AuthParser.parse(request: req)
            let validator = SigV4Validator(secretKey: secretKey)

            #expect(throws: S3Error.self) {
                try validator.validate(request: req, authInfo: authInfo)
            }
        }
    }

    @Test("Validate invalid date format")
    func testValidateInvalidDateFormat() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let fullDate = "20251129T22285"  // Missing digit
            let date = "20251129"
            let accessKey = "AKIAIOSFODNN7EXAMPLE"
            let secretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
            let region = "us-east-1"
            let service = "s3"
            let signedHeadersStr = "host;x-amz-content-sha256;x-amz-date"
            let signature = "abc123"
            let credential = "\(accessKey)/\(date)/\(region)/\(service)/aws4_request"
            let authHeader =
                "AWS4-HMAC-SHA256 Credential=\(credential), SignedHeaders=\(signedHeadersStr), Signature=\(signature)"

            let url = "https://examplebucket.s3.amazonaws.com/"
            let req = Request(application: app, method: .GET, url: URI(string: url), on: eventLoop)
            req.headers.add(name: "host", value: "examplebucket.s3.amazonaws.com")
            req.headers.add(name: "authorization", value: authHeader)
            req.headers.add(name: "x-amz-date", value: fullDate)
            req.headers.add(
                name: "x-amz-content-sha256",
                value: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")

            let authInfo = try S3AuthParser.parse(request: req)
            let validator = SigV4Validator(secretKey: secretKey)

            #expect(throws: S3Error.self) {
                try validator.validate(request: req, authInfo: authInfo)
            }
        }
    }

    @Test("Validate payload hash mismatch")
    func testValidatePayloadHashMismatch() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            // Must be a fresh, current date - a stale hardcoded one would trip the 15-minute
            // skew check first and the test would silently pass for the wrong reason (see
            // currentAWSDateStrings's doc comment).
            let (fullDate, date) = currentAWSDateStrings()
            let accessKey = "AKIAIOSFODNN7EXAMPLE"
            let secretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
            let region = "us-east-1"
            let service = "s3"
            let bodyContent = "test content"
            let bodyData = Data(bodyContent.utf8)
            let wrongHash = "0000000000000000000000000000000000000000000000000000000000000000"
            let signedHeadersStr = "host;x-amz-content-sha256;x-amz-date"
            let signature = "abc123"
            let credential = "\(accessKey)/\(date)/\(region)/\(service)/aws4_request"
            let authHeader =
                "AWS4-HMAC-SHA256 Credential=\(credential), SignedHeaders=\(signedHeadersStr), Signature=\(signature)"

            let url = "https://examplebucket.s3.amazonaws.com/testfile.txt"
            var buffer = ByteBufferAllocator().buffer(capacity: bodyData.count)
            buffer.writeBytes(bodyData)

            let req = Request(
                application: app,
                method: .PUT,
                url: URI(string: url),
                collectedBody: buffer,
                on: eventLoop
            )
            req.headers.add(name: "host", value: "examplebucket.s3.amazonaws.com")
            req.headers.add(name: "authorization", value: authHeader)
            req.headers.add(name: "x-amz-date", value: fullDate)
            req.headers.add(name: "x-amz-content-sha256", value: wrongHash)

            let authInfo = try S3AuthParser.parse(request: req)
            let validator = SigV4Validator(secretKey: secretKey)

            do {
                _ = try validator.validate(request: req, authInfo: authInfo)
                Issue.record("Expected validate to throw")
            } catch let error as S3Error {
                #expect(error.code == "InvalidDigest")
            }
        }
    }

    @Test("Validate PUT request with body using Soto")
    func testValidatePutWithBodyUsingSoto() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let accessKey = "AKIAIOSFODNN7EXAMPLE"
            let secretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
            let region = "us-east-1"
            let bodyContent = "test content"
            let bodyData = Data(bodyContent.utf8)



            // We'll manually sign a request using Soto's internal signer
            // Create the request
            let url = URL(string: "https://examplebucket.s3.us-east-1.amazonaws.com/testfile.txt")!
            var urlRequest = URLRequest(url: url)
            urlRequest.httpMethod = "PUT"
            urlRequest.httpBody = bodyData

            // Use Soto's AWSSigner to sign the request
            let signer = AWSSigner(
                credentials: StaticCredential(accessKeyId: accessKey, secretAccessKey: secretKey),
                name: "s3",
                region: region
            )

            let signedHeaders = signer.signHeaders(
                url: url,
                method: .PUT,
                headers: ["host": "examplebucket.s3.us-east-1.amazonaws.com"],
                body: .data(bodyData)
            )

            // Create Vapor request with signed headers
            let vaporUrl = "https://examplebucket.s3.us-east-1.amazonaws.com/testfile.txt"
            var buffer = ByteBufferAllocator().buffer(capacity: bodyData.count)
            buffer.writeBytes(bodyData)

            let req = Request(
                application: app,
                method: .PUT,
                url: URI(string: vaporUrl),
                collectedBody: buffer,
                on: eventLoop
            )

            for (key, value) in signedHeaders {
                req.headers.add(name: key, value: value)
            }

            let authInfo = try S3AuthParser.parse(request: req)
            let validator = SigV4Validator(secretKey: secretKey)
            let isValid = try validator.validate(request: req, authInfo: authInfo)

            #expect(isValid == true)
        }
    }

    @Test("Validate PUT with a percent-encoded semicolon in the key using Soto")
    func testValidatePutWithEncodedSemicolonUsingSoto() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let accessKey = "AKIAIOSFODNN7EXAMPLE"
            let secretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
            let region = "us-east-1"
            let bodyContent = "test content"
            let bodyData = Data(bodyContent.utf8)
            let host = "examplebucket.s3.us-east-1.amazonaws.com"

            // AWS CLI, Soto and Veeam all percent-encode `;` as `%3B` in the request line and
            // sign `%3B` in the canonical URI. Vapor's `URI.path` rewrites that escape back to
            // `;`, so without the canonical-URI variants this request fails with
            // SignatureDoesNotMatch even though the client signed correctly.
            let url = URL(string: "https://\(host)/a%3Bb.txt")!

            let signer = AWSSigner(
                credentials: StaticCredential(accessKeyId: accessKey, secretAccessKey: secretKey),
                name: "s3",
                region: region
            )
            let signedHeaders = signer.signHeaders(
                url: url,
                method: .PUT,
                headers: ["host": host],
                body: .data(bodyData)
            )

            var buffer = ByteBufferAllocator().buffer(capacity: bodyData.count)
            buffer.writeBytes(bodyData)
            let req = Request(
                application: app,
                method: .PUT,
                url: URI(string: url.absoluteString),
                collectedBody: buffer,
                on: eventLoop
            )
            for (key, value) in signedHeaders {
                req.headers.add(name: key, value: value)
            }

            let authInfo = try S3AuthParser.parse(request: req)
            let validator = SigV4Validator(secretKey: secretKey)
            #expect(try validator.validate(request: req, authInfo: authInfo) == true)
        }
    }

    @Test("Validate GET request with query parameters using Soto")
    func testValidateGetWithQueryParamsUsingSoto() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let accessKey = "AKIAIOSFODNN7EXAMPLE"
            let secretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
            let region = "us-east-1"


            // Use Soto's AWSSigner to sign the request
            let signer = AWSSigner(
                credentials: StaticCredential(accessKeyId: accessKey, secretAccessKey: secretKey),
                name: "s3",
                region: region
            )

            let url = URL(
                string:
                    "https://examplebucket.s3.us-east-1.amazonaws.com/?delimiter=/&max-keys=100&prefix=photos/"
            )!

            let signedHeaders = signer.signHeaders(
                url: url,
                method: .GET,
                headers: ["host": "examplebucket.s3.us-east-1.amazonaws.com"],
            )

            let req = Request(
                application: app, method: .GET, url: URI(string: url.absoluteString), on: eventLoop)

            for (key, value) in signedHeaders {
                req.headers.add(name: key, value: value)
            }

            let authInfo = try S3AuthParser.parse(request: req)
            let validator = SigV4Validator(secretKey: secretKey)
            let isValid = try validator.validate(request: req, authInfo: authInfo)

            #expect(isValid == true)
        }
    }

    @Test("A signed Content-Length: 0 still verifies when the header was dropped on the way")
    func testValidateSignedZeroContentLengthDropped() async throws {
        try await withApp { app in
            let accessKey = "AKIAIOSFODNN7EXAMPLE"
            let secretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
            let (fullDate, date) = currentAWSDateStrings()
            let path = "/bucket/folder/key.txt"

            // Signed by hand, to the SigV4 spec, as the AWS CRT client signs a DELETE: an
            // explicit zero length among the signed headers. (Soto's signer, used elsewhere in
            // this suite, leaves `content-length` out - the case that always worked.)
            let signedHeaderNames = "content-length;host;x-amz-content-sha256;x-amz-date"
            let canonicalRequest = [
                "DELETE", path, "",
                "content-length:0", "host:localhost:8091",
                "x-amz-content-sha256:UNSIGNED-PAYLOAD", "x-amz-date:\(fullDate)", "",
                signedHeaderNames, "UNSIGNED-PAYLOAD",
            ].joined(separator: "\n")
            func hmac(_ key: Data, _ message: String) -> Data {
                Data(HMAC<SHA256>.authenticationCode(for: Data(message.utf8), using: SymmetricKey(data: key)))
            }
            let scope = "\(date)/us-east-1/s3/aws4_request"
            let stringToSign = [
                "AWS4-HMAC-SHA256", fullDate, scope,
                SHA256.hash(data: Data(canonicalRequest.utf8)).hexString(),
            ].joined(separator: "\n")
            let signingKey = ["us-east-1", "s3", "aws4_request"].reduce(
                hmac(Data("AWS4\(secretKey)".utf8), date)
            ) { hmac($0, $1) }
            let signature = hmac(signingKey, stringToSign).map { String(format: "%02x", $0) }.joined()

            func request(contentLength: String?, body: String? = nil) -> Request {
                let req = Request(
                    application: app, method: .DELETE, url: URI(string: path),
                    collectedBody: body.map { ByteBuffer(string: $0) },
                    on: app.eventLoopGroup.next())
                req.headers.add(name: "host", value: "localhost:8091")
                req.headers.add(name: "x-amz-date", value: fullDate)
                req.headers.add(name: "x-amz-content-sha256", value: "UNSIGNED-PAYLOAD")
                req.headers.add(
                    name: "authorization",
                    value:
                        "AWS4-HMAC-SHA256 Credential=\(accessKey)/\(scope), SignedHeaders=\(signedHeaderNames), Signature=\(signature)"
                )
                if let contentLength { req.headers.add(name: "content-length", value: contentLength) }
                return req
            }
            func isValid(_ req: Request) throws -> Bool {
                try SigV4Validator(secretKey: secretKey)
                    .validate(request: req, authInfo: try S3AuthParser.parse(request: req))
            }

            // As sent, and as a peer sees it after a forward: the header gone, nothing else
            // changed. Both are the request the client signed.
            let asSent = try isValid(request(contentLength: "0"))
            let headerDropped = try isValid(request(contentLength: nil))
            #expect(asSent)
            #expect(headerDropped)

            // A different length is a different request, header present or not...
            let otherLength = try isValid(request(contentLength: "9"))
            #expect(!otherLength)
            // ...and only an empty request is read as zero: with a body and no header there is
            // no telling what length was signed, so that stays a mismatch.
            let droppedWithBody = try isValid(request(contentLength: nil, body: "not empty"))
            #expect(!droppedWithBody)
        }
    }

    @Test("Validate request time more than 15 minutes skewed is rejected")
    func testValidateRequestTimeTooSkewed() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            // Deliberately stale - far outside the 15-minute tolerance, unlike
            // currentAWSDateStrings() which the other tests use to stay fresh.
            let staleDate = Date().addingTimeInterval(-3600)
            let formatter = DateFormatter()
            formatter.dateFormat = "yyyyMMdd'T'HHmmss'Z'"
            formatter.timeZone = TimeZone(identifier: "UTC")
            let fullDate = formatter.string(from: staleDate)
            let date = String(fullDate.prefix(8))

            let accessKey = "AKIAIOSFODNN7EXAMPLE"
            let secretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
            let region = "us-east-1"
            let service = "s3"
            let signedHeadersStr = "host;x-amz-content-sha256;x-amz-date"
            let credential = "\(accessKey)/\(date)/\(region)/\(service)/aws4_request"
            let authHeader =
                "AWS4-HMAC-SHA256 Credential=\(credential), SignedHeaders=\(signedHeadersStr), Signature=abc123"

            let url = "https://examplebucket.s3.amazonaws.com/testfile.txt"
            let req = Request(application: app, method: .GET, url: URI(string: url), on: eventLoop)
            req.headers.add(name: "host", value: "examplebucket.s3.amazonaws.com")
            req.headers.add(name: "authorization", value: authHeader)
            req.headers.add(name: "x-amz-date", value: fullDate)
            req.headers.add(
                name: "x-amz-content-sha256",
                value: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")

            let authInfo = try S3AuthParser.parse(request: req)
            let validator = SigV4Validator(secretKey: secretKey)

            do {
                _ = try validator.validate(request: req, authInfo: authInfo)
                Issue.record("Expected validate to throw")
            } catch let error as S3Error {
                #expect(error.code == "RequestTimeTooSkewed")
            }
        }
    }

    @Test("a presigned URL dated in the future is not yet valid, however long its expiry")
    func testPresignedURLDatedInTheFutureIsRejected() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            // Signed for two days from now with a 7-day expiry. The window must run FORWARD from
            // the signed instant - a symmetric `abs(skew) < expires` check would accept this now,
            // effectively doubling every presigned URL's usable lifetime.
            let futureDate = Date().addingTimeInterval(2 * 24 * 3600)
            let formatter = DateFormatter()
            formatter.dateFormat = "yyyyMMdd'T'HHmmss'Z'"
            formatter.timeZone = TimeZone(identifier: "UTC")
            let fullDate = formatter.string(from: futureDate)
            let date = String(fullDate.prefix(8))

            let accessKey = "AKIAIOSFODNN7EXAMPLE"
            let secretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
            let credential = "\(accessKey)/\(date)/us-east-1/s3/aws4_request"
            let encodedCredential =
                credential.addingPercentEncoding(withAllowedCharacters: .alphanumerics) ?? credential

            let url =
                "https://examplebucket.s3.amazonaws.com/test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=\(encodedCredential)&X-Amz-Date=\(fullDate)&X-Amz-Expires=604800&X-Amz-SignedHeaders=host&X-Amz-Signature=abc123"
            let req = Request(application: app, method: .GET, url: URI(string: url), on: eventLoop)
            req.headers.add(name: "host", value: "examplebucket.s3.amazonaws.com")

            let authInfo = try S3AuthParser.parse(request: req)
            let validator = SigV4Validator(secretKey: secretKey)

            do {
                _ = try validator.validate(request: req, authInfo: authInfo)
                Issue.record("Expected a not-yet-valid presigned URL to be rejected")
            } catch let error as S3Error {
                #expect(error.code == "AccessDenied")
            }
        }
    }

    @Test("Parse from header - Unsupported algorithm is rejected")
    func testParseFromHeaderUnsupportedAlgorithm() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let authHeader =
                "AWS4-HMAC-SHA1 Credential=AKIAIOSFODNN7EXAMPLE/20251129/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc123"

            let req = Request(application: app, method: .GET, url: URI(string: "/"), on: eventLoop)
            req.headers.add(name: "authorization", value: authHeader)

            do {
                _ = try S3AuthParser.parse(request: req)
                Issue.record("Expected parse to throw")
            } catch let error as S3Error {
                #expect(error.code == "AuthorizationHeaderMalformed")
            }
        }
    }

    @Test("Parse from query - Unsupported algorithm is rejected")
    func testParseFromQueryUnsupportedAlgorithm() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let url =
                "https://examplebucket.s3.amazonaws.com/test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA1&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20251129%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20251129T120000Z&X-Amz-Expires=3600&X-Amz-SignedHeaders=host&X-Amz-Signature=abc123"
            let req = Request(application: app, method: .GET, url: URI(string: url), on: eventLoop)

            do {
                _ = try S3AuthParser.parse(request: req)
                Issue.record("Expected parse to throw")
            } catch let error as S3Error {
                #expect(error.code == "AuthorizationQueryParametersError")
            }
        }
    }

    @Test("Validate with a genuinely wrong secret key is rejected as AccessDenied")
    func testAuthenticateRequestWrongSecretKeyIsAccessDenied() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let accessKey = "AKIAIOSFODNN7EXAMPLE"
            let signingSecretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
            let region = "us-east-1"

            let url = URL(string: "https://examplebucket.s3.us-east-1.amazonaws.com/testfile.txt")!
            let signer = AWSSigner(
                credentials: StaticCredential(
                    accessKeyId: accessKey, secretAccessKey: signingSecretKey),
                name: "s3",
                region: region
            )
            let signedHeaders = signer.signHeaders(
                url: url, method: .GET, headers: ["host": "examplebucket.s3.us-east-1.amazonaws.com"],
                body: .none)

            let req = Request(
                application: app, method: .GET,
                url: URI(string: "https://examplebucket.s3.us-east-1.amazonaws.com/testfile.txt"),
                on: eventLoop)
            for (key, value) in signedHeaders {
                req.headers.add(name: key, value: value)
            }

            let authInfo = try S3AuthParser.parse(request: req)
            // A different secret key than the one actually used to sign - the computed
            // signature genuinely won't match, unlike the other tests above which reject
            // before ever reaching signature computation.
            let validator = SigV4Validator(secretKey: "wrongSecretKeyEntirely1234567890")
            let isValid = try validator.validate(request: req, authInfo: authInfo)

            #expect(isValid == false)
        }
    }

    // MARK: - Region validation (ALARIK_REGION / AlarikRegion)

    @Test("a request correctly signed for the default region validates")
    func testValidateAcceptsDefaultRegion() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let accessKey = "AKIAIOSFODNN7EXAMPLE"
            let secretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"

            let signer = AWSSigner(
                credentials: StaticCredential(accessKeyId: accessKey, secretAccessKey: secretKey),
                name: "s3", region: AlarikRegion.default)

            let url = URL(string: "https://examplebucket.s3.amazonaws.com/testfile.txt")!
            let signedHeaders = signer.signHeaders(
                url: url, method: .GET, headers: ["host": "examplebucket.s3.amazonaws.com"],
                body: .none)

            let req = Request(
                application: app, method: .GET, url: URI(string: url.absoluteString), on: eventLoop)
            for (key, value) in signedHeaders {
                req.headers.add(name: key, value: value)
            }

            let authInfo = try S3AuthParser.parse(request: req)
            let validator = SigV4Validator(secretKey: secretKey)
            #expect(try validator.validate(request: req, authInfo: authInfo) == true)
        }
    }

    @Test("a header-signed request for the wrong region is rejected with AuthorizationHeaderMalformed")
    func testValidateRejectsWrongRegionHeaderAuth() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let accessKey = "AKIAIOSFODNN7EXAMPLE"
            let secretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"

            // Deliberately signed for a region that isn't Alarik's configured region
            // (AlarikRegion.default, "us-east-1", since ALARIK_REGION isn't set in tests).
            let signer = AWSSigner(
                credentials: StaticCredential(accessKeyId: accessKey, secretAccessKey: secretKey),
                name: "s3", region: "eu-west-1")

            let url = URL(string: "https://examplebucket.s3.eu-west-1.amazonaws.com/testfile.txt")!
            let signedHeaders = signer.signHeaders(
                url: url, method: .GET, headers: ["host": "examplebucket.s3.eu-west-1.amazonaws.com"],
                body: .none)

            let req = Request(
                application: app, method: .GET, url: URI(string: url.absoluteString), on: eventLoop)
            for (key, value) in signedHeaders {
                req.headers.add(name: key, value: value)
            }

            let authInfo = try S3AuthParser.parse(request: req)
            #expect(authInfo.region == "eu-west-1")

            let validator = SigV4Validator(secretKey: secretKey)
            do {
                _ = try validator.validate(request: req, authInfo: authInfo)
                Issue.record("Expected validate to throw a region-mismatch error")
            } catch let error as S3Error {
                #expect(error.code == "AuthorizationHeaderMalformed")
                #expect(error.status == .badRequest)
                #expect(error.message.contains("'eu-west-1'"))
                #expect(error.message.contains("'\(AlarikRegion.default)'"))
            }
        }
    }

    @Test("a query-signed (presigned URL) request for the wrong region is rejected with AuthorizationQueryParametersError")
    func testValidateRejectsWrongRegionQueryAuth() async throws {
        try await withApp { app in
            let eventLoop = app.eventLoopGroup.next()

            let accessKey = "AKIAIOSFODNN7EXAMPLE"
            let secretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"

            let signer = AWSSigner(
                credentials: StaticCredential(accessKeyId: accessKey, secretAccessKey: secretKey),
                name: "s3", region: "ap-south-1")

            let url = URL(string: "https://examplebucket.s3.ap-south-1.amazonaws.com/testfile.txt")!
            let presignedURL = signer.signURL(
                url: url, method: .GET, headers: ["host": "examplebucket.s3.ap-south-1.amazonaws.com"],
                expires: .seconds(3600))

            let req = Request(
                application: app, method: .GET, url: URI(string: presignedURL.absoluteString),
                on: eventLoop)
            req.headers.add(name: "host", value: "examplebucket.s3.ap-south-1.amazonaws.com")

            let authInfo = try S3AuthParser.parse(request: req)
            #expect(authInfo.region == "ap-south-1")
            #expect(authInfo.expires != nil)

            let validator = SigV4Validator(secretKey: secretKey)
            do {
                _ = try validator.validate(request: req, authInfo: authInfo)
                Issue.record("Expected validate to throw a region-mismatch error")
            } catch let error as S3Error {
                #expect(error.code == "AuthorizationQueryParametersError")
                #expect(error.status == .badRequest)
                #expect(error.message.contains("'ap-south-1'"))
                #expect(error.message.contains("'\(AlarikRegion.default)'"))
            }
        }
    }
}
