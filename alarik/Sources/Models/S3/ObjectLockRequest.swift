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

/// The Object Lock settings a client asks for on a new object - the `x-amz-object-lock-*`
/// headers of PutObject, CopyObject and CreateMultipartUpload (verified against the PutObject
/// API reference). A multipart upload keeps them in its `MultipartUploadMeta` until completion.
struct ObjectLockRequest: Codable, Equatable, Sendable {
    var retention: ObjectRetention?
    var legalHold: Bool?

    static let modeHeader = "x-amz-object-lock-mode"
    static let retainUntilHeader = "x-amz-object-lock-retain-until-date"
    static let legalHoldHeader = "x-amz-object-lock-legal-hold"
    static let bypassGovernanceHeader = "x-amz-bypass-governance-retention"
    private static let eventHoldHeaderPrefix = "x-amz-object-lock-event-hold"

    /// nil when the request carries no Object Lock header at all.
    static func parse(headers: HTTPHeaders, now: Date = Date(), requestId: String) throws
        -> ObjectLockRequest?
    {
        // Ignoring a hold the client asked for would store the object less protected than it
        // was told, so an unsupported one is refused outright.
        if headers.contains(where: { $0.name.lowercased().hasPrefix(eventHoldHeaderPrefix) }) {
            throw ObjectLockXML.eventHoldUnsupported(requestId)
        }

        let mode = headers.first(name: modeHeader)
        let retainUntil = headers.first(name: retainUntilHeader)
        let legalHoldValue = headers.first(name: legalHoldHeader)
        guard mode != nil || retainUntil != nil || legalHoldValue != nil else { return nil }

        var request = ObjectLockRequest()
        if mode != nil || retainUntil != nil {
            guard let mode, let retainUntil else {
                throw invalidArgument(
                    "\(retainUntilHeader) and \(modeHeader) must both be supplied.", requestId)
            }
            guard let parsedMode = ObjectLockMode(rawValue: mode) else {
                throw invalidArgument("Unknown wormMode directive.", requestId)
            }
            guard let date = parseTimestamp(retainUntil) else {
                throw invalidArgument(
                    "The retain until date must be provided in ISO 8601 format.", requestId)
            }
            request.retention = try validated(
                ObjectRetention(mode: parsedMode, retainUntil: date), now: now, requestId: requestId)
        }
        if let legalHoldValue {
            guard let status = LegalHoldStatus(rawValue: legalHoldValue) else {
                throw invalidArgument("Legal hold status must be ON or OFF.", requestId)
            }
            request.legalHold = status == .on
        }
        return request
    }

    /// Whether the caller asks to override a governance retention. Compliance retention and
    /// legal holds are untouched by it (verified against the Object Lock user guide).
    static func bypassesGovernance(_ headers: HTTPHeaders) -> Bool {
        headers.first(name: bypassGovernanceHeader)?.lowercased() == "true"
    }

    /// A retention a client may set: in the future, and no further than S3 allows.
    static func validated(_ retention: ObjectRetention, now: Date, requestId: String) throws
        -> ObjectRetention
    {
        guard retention.retainUntil > now else {
            throw invalidArgument("The retain until date must be in the future!", requestId)
        }
        var calendar = Calendar(identifier: .gregorian)
        calendar.timeZone = TimeZone(secondsFromGMT: 0)!
        let years = ObjectLockState.maximumRetentionYears
        if let latest = calendar.date(byAdding: .year, value: years, to: now),
            retention.retainUntil > latest.addingTimeInterval(86_400)
        {
            throw invalidArgument(
                "The retain until date must be within \(years) years.", requestId)
        }
        return retention
    }

    private static func invalidArgument(_ message: String, _ requestId: String) -> S3Error {
        S3Error(status: .badRequest, code: "InvalidArgument", message: message, requestId: requestId)
    }

    /// Parses an ISO 8601 timestamp: `YYYY-MM-DDThh:mm:ss`, any number of fractional digits,
    /// then `Z`, a numeric offset, or nothing (read as UTC). Plain arithmetic rather than
    /// `ISO8601DateFormatter`, which accepts fractional seconds either always or never - and
    /// backup software sends two digits where the SDKs send three or none.
    static func parseTimestamp(_ raw: String) -> Date? {
        let bytes = Array(raw.utf8)
        guard bytes.count >= 19 else { return nil }

        func number(_ range: Range<Int>) -> Int? {
            var value = 0
            for index in range {
                guard index < bytes.count, (48...57).contains(bytes[index]) else { return nil }
                value = value * 10 + Int(bytes[index] - 48)
            }
            return value
        }
        func byte(_ index: Int, isOneOf candidates: String) -> Bool {
            index < bytes.count && candidates.utf8.contains(bytes[index])
        }

        guard let year = number(0..<4), byte(4, isOneOf: "-"),
            let month = number(5..<7), byte(7, isOneOf: "-"),
            let day = number(8..<10), byte(10, isOneOf: "Tt "),
            let hour = number(11..<13), byte(13, isOneOf: ":"),
            let minute = number(14..<16), byte(16, isOneOf: ":"),
            let second = number(17..<19)
        else { return nil }

        let isLeapYear = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
        let daysInMonth = [31, isLeapYear ? 29 : 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
        guard (1...12).contains(month), (1...daysInMonth[month - 1]).contains(day),
            hour < 24, minute < 60, second < 60
        else { return nil }

        var index = 19
        var fraction = 0.0
        if byte(index, isOneOf: ".,") {
            index += 1
            let start = index
            var scale = 0.1
            while index < bytes.count, (48...57).contains(bytes[index]) {
                fraction += Double(bytes[index] - 48) * scale
                scale /= 10
                index += 1
            }
            guard index > start else { return nil }
        }

        var offsetSeconds = 0
        if index < bytes.count {
            if byte(index, isOneOf: "Zz") {
                index += 1
            } else if byte(index, isOneOf: "+-") {
                let sign = bytes[index] == UInt8(ascii: "-") ? -1 : 1
                guard let offsetHours = number(index + 1..<index + 3), offsetHours < 24 else {
                    return nil
                }
                index += 3
                if byte(index, isOneOf: ":") { index += 1 }
                guard let offsetMinutes = number(index..<index + 2), offsetMinutes < 60 else {
                    return nil
                }
                index += 2
                offsetSeconds = sign * (offsetHours * 3600 + offsetMinutes * 60)
            }
            guard index == bytes.count else { return nil }
        }

        // Days since 1970-01-01 in the proleptic Gregorian calendar.
        let shiftedYear = month <= 2 ? year - 1 : year
        let era = (shiftedYear >= 0 ? shiftedYear : shiftedYear - 399) / 400
        let yearOfEra = shiftedYear - era * 400
        let dayOfYear = (153 * (month > 2 ? month - 3 : month + 9) + 2) / 5 + day - 1
        let dayOfEra = yearOfEra * 365 + yearOfEra / 4 - yearOfEra / 100 + dayOfYear
        let days = era * 146_097 + dayOfEra - 719_468

        let seconds = days * 86_400 + hour * 3600 + minute * 60 + second - offsetSeconds
        return Date(timeIntervalSince1970: Double(seconds) + fraction)
    }
}

enum LegalHoldStatus: String {
    case on = "ON"
    case off = "OFF"

    init(_ isOn: Bool) { self = isOn ? .on : .off }
}

extension ObjectRetention {
    /// Parses a PutObjectRetention body. Mode and date are each optional in the schema
    /// (verified against the API reference): a body with neither clears the retention, which
    /// is how a governance retention is removed.
    static func parse(xml: String, now: Date = Date(), requestId: String) throws -> ObjectRetention? {
        guard ObjectLockXML.contains("Retention", in: xml) else {
            throw ObjectLockXML.malformed(requestId)
        }
        try ObjectLockXML.rejectEventHold(in: xml, requestId: requestId)

        let mode = ObjectLockXML.text(of: "Mode", in: xml)
        let retainUntil = ObjectLockXML.text(of: "RetainUntilDate", in: xml)
        if mode == nil, retainUntil == nil { return nil }
        guard let mode = mode.flatMap(ObjectLockMode.init),
            let date = retainUntil.flatMap(ObjectLockRequest.parseTimestamp)
        else {
            throw ObjectLockXML.malformed(requestId)
        }
        return try ObjectLockRequest.validated(
            ObjectRetention(mode: mode, retainUntil: date), now: now, requestId: requestId)
    }

    func toXML() -> String {
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Retention xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Mode>\(mode.rawValue)</Mode><RetainUntilDate>\(retainUntilString)</RetainUntilDate></Retention>"
    }
}

extension LegalHoldStatus {
    /// Parses a PutObjectLegalHold body.
    static func parse(xml: String, requestId: String) throws -> LegalHoldStatus {
        guard
            let status = ObjectLockXML.text(of: "Status", in: xml)
                .flatMap({ LegalHoldStatus(rawValue: $0) })
        else {
            throw ObjectLockXML.malformed(requestId)
        }
        return status
    }

    func toXML() -> String {
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><LegalHold xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Status>\(rawValue)</Status></LegalHold>"
    }
}

/// Element extraction for the three small Object Lock request bodies, in the regex style the
/// other request-XML parsers here use (`Tagging.parse`).
enum ObjectLockXML {
    /// The trimmed text of the first `<element>`, attributes allowed, or nil when absent.
    static func text(of element: String, in xml: String) -> String? {
        let pattern = "<\(element)(?:\\s[^>]*)?>(.*?)</\(element)>"
        guard
            let regex = try? NSRegularExpression(
                pattern: pattern, options: [.dotMatchesLineSeparators]),
            let match = regex.firstMatch(in: xml, range: NSRange(xml.startIndex..., in: xml)),
            let range = Range(match.range(at: 1), in: xml)
        else { return nil }
        return String(xml[range]).trimmingCharacters(in: .whitespacesAndNewlines).xmlUnescaped
    }

    /// Whether `<element>` opens anywhere in `xml`, self-closing form included.
    static func contains(_ element: String, in xml: String) -> Bool {
        xml.range(of: "<\(element)(?=[\\s/>])", options: .regularExpression) != nil
    }

    static func malformed(_ requestId: String) -> S3Error {
        S3Error(
            status: .badRequest, code: "MalformedXML",
            message:
                "The XML you provided was not well-formed or did not validate against our published schema.",
            requestId: requestId)
    }

    static func eventHoldUnsupported(_ requestId: String) -> S3Error {
        S3Error(
            status: .notImplemented, code: "NotImplemented",
            message: "Object Lock event holds are not supported.", requestId: requestId)
    }

    static func rejectEventHold(in xml: String, requestId: String) throws {
        if xml.contains("EventHold") { throw eventHoldUnsupported(requestId) }
    }
}
