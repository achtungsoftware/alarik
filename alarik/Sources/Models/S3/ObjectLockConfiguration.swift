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

/// A bucket's Object Lock configuration (`?object-lock`). Its presence on a `Bucket` IS "Object
/// Lock enabled": S3 has no disabled form, and once set it can never be removed (verified
/// against the Object Lock user guide).
struct ObjectLockConfiguration: Codable, Equatable, Sendable {
    /// Retention given to every new version that does not bring its own, or nil for none.
    var defaultRetention: DefaultRetention?

    struct DefaultRetention: Codable, Equatable, Sendable {
        var mode: ObjectLockMode
        /// Exactly one of the two is set (verified against the DefaultRetention API reference).
        var days: Int?
        var years: Int?

        static let maximumDays = 36_500

        func retention(from createdAt: Date) -> ObjectRetention {
            let retainUntil: Date
            if let years {
                var calendar = Calendar(identifier: .gregorian)
                calendar.timeZone = TimeZone(secondsFromGMT: 0)!
                retainUntil =
                    calendar.date(byAdding: .year, value: years, to: createdAt)
                    ?? createdAt.addingTimeInterval(Double(years) * 365 * 86_400)
            } else {
                retainUntil = createdAt.addingTimeInterval(Double(days ?? 0) * 86_400)
            }
            return ObjectRetention(mode: mode, retainUntil: retainUntil)
        }
    }

    /// Parses a PutObjectLockConfiguration body. `ObjectLockEnabled` and `Rule` are both
    /// optional (verified against the API reference); a configuration without a rule clears
    /// the default retention.
    static func parse(xml: String, requestId: String) throws -> ObjectLockConfiguration {
        guard ObjectLockXML.contains("ObjectLockConfiguration", in: xml) else {
            throw ObjectLockXML.malformed(requestId)
        }
        if let enabled = ObjectLockXML.text(of: "ObjectLockEnabled", in: xml), enabled != "Enabled" {
            throw ObjectLockXML.malformed(requestId)
        }
        try ObjectLockXML.rejectEventHold(in: xml, requestId: requestId)

        guard let rule = ObjectLockXML.text(of: "Rule", in: xml) else {
            return ObjectLockConfiguration(defaultRetention: nil)
        }
        guard let retention = ObjectLockXML.text(of: "DefaultRetention", in: rule),
            let mode = ObjectLockXML.text(of: "Mode", in: retention).flatMap(ObjectLockMode.init)
        else {
            throw ObjectLockXML.malformed(requestId)
        }

        let days = ObjectLockXML.text(of: "Days", in: retention)
        let years = ObjectLockXML.text(of: "Years", in: retention)
        // One period, never both and never neither.
        guard (days == nil) != (years == nil) else { throw ObjectLockXML.malformed(requestId) }

        let invalidPeriod = S3Error(
            status: .badRequest, code: "InvalidArgument",
            message:
                "Default retention period must be a positive integer of at most \(DefaultRetention.maximumDays) days or \(ObjectLockState.maximumRetentionYears) years.",
            requestId: requestId)
        if let days {
            guard let value = Int(days), (1...DefaultRetention.maximumDays).contains(value) else {
                throw invalidPeriod
            }
            return ObjectLockConfiguration(
                defaultRetention: DefaultRetention(mode: mode, days: value, years: nil))
        }
        guard let value = years.flatMap(Int.init),
            (1...ObjectLockState.maximumRetentionYears).contains(value)
        else { throw invalidPeriod }
        return ObjectLockConfiguration(
            defaultRetention: DefaultRetention(mode: mode, days: nil, years: value))
    }

    func toXML() -> String {
        var rule = ""
        if let defaultRetention {
            let period =
                defaultRetention.years.map { "<Years>\($0)</Years>" }
                ?? "<Days>\(defaultRetention.days ?? 0)</Days>"
            rule =
                "<Rule><DefaultRetention><Mode>\(defaultRetention.mode.rawValue)</Mode>\(period)</DefaultRetention></Rule>"
        }
        return
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ObjectLockConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><ObjectLockEnabled>Enabled</ObjectLockEnabled>\(rule)</ObjectLockConfiguration>"
    }
}
