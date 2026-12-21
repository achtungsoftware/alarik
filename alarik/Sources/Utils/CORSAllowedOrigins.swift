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

/// Browser origins allowed to call Alarik on top of the console's own (`CONSOLE_BASE_URL`), read
/// from `CORS_ALLOWED_ORIGINS` as a comma-separated list.
///
/// Why: `CONSOLE_BASE_URL` names the console and is also where the OIDC redirect points, so a
/// second browser app (another UI, a dashboard) calling the console's `/api/v1` routes cannot be
/// expressed by moving it. This list adds that app's origin next to the console's.
///
/// S3 routes are not affected - `AlarikCORSMiddleware` answers those from the bucket's own CORS
/// rules.
///
/// The CORS middleware compares origins as exact strings, so an entry no browser would ever send
/// as an `Origin` header (a trailing slash, a path, no scheme, a non-HTTP scheme, a default, empty
/// or out-of-range port) fails boot instead of being accepted and then silently never matching.
/// Entries are lowercased because browsers send the scheme and host in lowercase.
enum CORSAllowedOrigins {
    static func resolve() throws -> [String] {
        try parse(Environment.sanitizedGet("CORS_ALLOWED_ORIGINS"))
    }

    static func parse(_ raw: String?) throws -> [String] {
        guard let raw else { return [] }
        return try raw.split(separator: ",")
            .map { $0.trimmingCharacters(in: .whitespaces) }
            .filter { !$0.isEmpty }
            .map { entry in
                guard isOrigin(entry) else {
                    throw CORSAllowedOriginsError(
                        description:
                            "CORS_ALLOWED_ORIGINS entry \"\(entry)\" is not an origin - write it as http://host[:port] or https://host[:port], with no path, trailing slash or default port (browsers leave :80 and :443 out of the Origin header), e.g. https://app.example.com."
                    )
                }
                return entry.lowercased()
            }
    }

    private static func isOrigin(_ value: String) -> Bool {
        guard let components = URLComponents(string: value),
            let host = components.host, !host.isEmpty, !host.contains("*"),
            let scheme = components.scheme?.lowercased(), scheme == "http" || scheme == "https",
            components.path.isEmpty, components.query == nil, components.fragment == nil,
            components.user == nil, components.password == nil
        else {
            return false
        }
        // `URLComponents` percent-decodes the host but leaves the path empty, so without this
        // comparison `https://app.example.com%2Ffoo` would pass as the host `app.example.com/foo`
        // - something no browser can put in an `Origin` header.
        guard components.percentEncodedHost == host else { return false }
        // Rebuilding the origin the way a browser serializes it rejects the spellings it never
        // sends: an empty port (`https://host:`), a leading zero (`:080`), and a default port,
        // which browsers leave out entirely - each would otherwise be accepted and never match.
        guard let port = components.port else {
            return value.lowercased() == "\(scheme)://\(host.lowercased())"
        }
        // `URLComponents` also accepts ports outside the 16-bit range, e.g. `:99999`.
        guard port != (scheme == "https" ? 443 : 80), (1...65535).contains(port) else {
            return false
        }
        return value.lowercased() == "\(scheme)://\(host.lowercased()):\(port)"
    }
}

/// Thrown from `configure(app:)` on a `CORS_ALLOWED_ORIGINS` entry that can never match - see
/// `CORSAllowedOrigins`.
struct CORSAllowedOriginsError: Error, CustomStringConvertible {
    let description: String
}
