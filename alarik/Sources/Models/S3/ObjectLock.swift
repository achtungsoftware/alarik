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

/// S3 Object Lock retention modes (verified against the Object Lock user guide). `compliance`
/// can be lifted by nobody before its date; `governance` by a caller who asks for it explicitly
/// (`x-amz-bypass-governance-retention`).
enum ObjectLockMode: String, Codable, Sendable, CaseIterable {
    case governance = "GOVERNANCE"
    case compliance = "COMPLIANCE"
}

/// A retention period on one object version: until `retainUntil` the version cannot be
/// permanently deleted.
///
/// The date is held as whole milliseconds - S3's own precision - rather than as a `Date`. A
/// `Date` is a binary fraction of a second: stored and read back it can land a hair below the
/// instant the client named, which reads back as the previous millisecond and makes re-sending
/// the very same date look like an attempt to shorten the retention.
struct ObjectRetention: Codable, Equatable, Sendable {
    var mode: ObjectLockMode
    private var retainUntilMilliseconds: Int64

    init(mode: ObjectLockMode, retainUntil: Date) {
        self.mode = mode
        self.retainUntilMilliseconds = Int64((retainUntil.timeIntervalSince1970 * 1000).rounded())
    }

    var retainUntil: Date {
        Date(timeIntervalSince1970: Double(retainUntilMilliseconds) / 1000)
    }

    /// `retainUntil` as S3 reports it: ISO 8601 in UTC with milliseconds.
    var retainUntilString: String {
        let seconds = retainUntilMilliseconds.quotientAndRemainder(dividingBy: 1000)
        let wholeSecond = Date(timeIntervalSince1970: Double(seconds.quotient)).iso8601String
        return wholeSecond.dropLast(4) + String(format: "%03dZ", Int(seconds.remainder))
    }

    func isActive(at date: Date) -> Bool { retainUntil > date }

    private enum CodingKeys: String, CodingKey {
        case mode
        case retainUntilMilliseconds = "retainUntil"
    }
}

/// The Object Lock state of one object version, stored in its `ObjectMeta` header (and so in
/// every replica and every EC shard of it).
struct ObjectLockState: Codable, Equatable, Sendable {
    var retention: ObjectRetention?

    /// nil when no legal hold was ever applied, which S3 reports differently from `OFF`
    /// (verified against the HeadObject API reference).
    var legalHold: Bool?

    /// When a client last changed this state. Replicas of one version order their copies by it
    /// (`merged`), so a copy that travelled late cannot undo a newer change.
    var modifiedAt: Date

    /// A version nothing has locked yet - where its first change starts from.
    static let unlocked = ObjectLockState(retention: nil, legalHold: nil, modifiedAt: .distantPast)

    /// The S3 error body of every delete or change Object Lock refuses.
    static let deniedMessage = "Access Denied because object protected by object lock."

    /// The longest retention S3 accepts (verified against the Object Lock user guide).
    static let maximumRetentionYears = 100

    var isLegalHoldOn: Bool { legalHold == true }

    /// Whether a permanent delete of this version is refused at `date`. A legal hold and a
    /// compliance retention hold for everyone; a governance retention gives way to a caller
    /// that bypasses it.
    func blocksDeletion(at date: Date = Date(), bypassGovernance: Bool) -> Bool {
        if isLegalHoldOn { return true }
        guard let retention, retention.isActive(at: date) else { return false }
        switch retention.mode {
        case .compliance: return true
        case .governance: return !bypassGovernance
        }
    }

    /// Whether a PutObjectRetention may replace `current` with `proposed` (nil clears it).
    /// An active retention can always be extended in its own mode; shortening it, clearing it
    /// or changing its mode is refused in compliance mode and needs the bypass in governance
    /// mode (verified against the Object Lock user guide). An expired retention binds nothing.
    static func permitsRetentionChange(
        from current: ObjectRetention?, to proposed: ObjectRetention?, bypassGovernance: Bool,
        at date: Date = Date()
    ) -> Bool {
        guard let current, current.isActive(at: date) else { return true }
        let extendsInPlace =
            proposed.map { $0.mode == current.mode && $0.retainUntil >= current.retainUntil } ?? false
        switch current.mode {
        case .compliance: return extendsInPlace
        case .governance: return extendsInPlace || bypassGovernance
        }
    }

    /// This state after a client change made at `date`. The stamp always moves forward, even
    /// when the clock did not, so `merged` can order any two changes to one version.
    func changed(at date: Date = Date(), _ change: (inout ObjectLockState) -> Void) -> ObjectLockState {
        var next = self
        change(&next)
        next.modifiedAt = max(date, modifiedAt.addingTimeInterval(0.001))
        return next
    }

    /// The state a version takes when two copies of it disagree: the later change wins, except
    /// that nothing written while a compliance retention was still running may shorten, lift
    /// or downgrade it. Used wherever a replica or shard header arrives for a version this node
    /// already holds, so a copy that is stale (a delayed push, a metadata rewrite coordinated
    /// by a node that had not caught up) cannot weaken a lock.
    static func merged(_ first: ObjectLockState?, _ second: ObjectLockState?) -> ObjectLockState? {
        guard let first else { return second }
        guard let second else { return first }
        var (newer, older) = first.modifiedAt >= second.modifiedAt ? (first, second) : (second, first)
        if let floor = older.retention, floor.mode == .compliance, floor.isActive(at: newer.modifiedAt) {
            let keepsFloor =
                newer.retention.map { $0.mode == .compliance && $0.retainUntil >= floor.retainUntil }
                ?? false
            if !keepsFloor { newer.retention = floor }
        }
        return newer
    }

    /// The lock a newly written version starts with: what the request asked for, else the
    /// bucket's default retention counted from the version's creation (verified against the
    /// Object Lock user guide: explicit settings override the bucket default). nil when the
    /// bucket has no Object Lock or nothing applies.
    static func forNewObject(
        request: ObjectLockRequest?, bucket: ObjectLockConfiguration?, createdAt: Date
    ) -> ObjectLockState? {
        guard let bucket else { return nil }
        let retention = request?.retention ?? bucket.defaultRetention?.retention(from: createdAt)
        let legalHold = request?.legalHold
        guard retention != nil || legalHold != nil else { return nil }
        return ObjectLockState(retention: retention, legalHold: legalHold, modifiedAt: createdAt)
    }
}

/// Why a stored version's bytes are being removed, which decides whether Object Lock applies.
/// Every removal in the storage layer names one, so a new delete path cannot skip the check
/// by omission.
enum ObjectRemoval: Sendable, Equatable {
    /// The version is being deleted for good - by a client, a lifecycle rule or the console.
    /// Refused while it is locked.
    case delete(bypassGovernance: Bool)

    /// Only this node's copy goes; the version itself lives on (a rebalance reclaim, the
    /// rollback of a write that was never acknowledged). Object Lock protects versions, not
    /// where they are placed, so this is never refused.
    case relocation

    func isRefused(by lock: ObjectLockState?, at date: Date = Date()) -> Bool {
        guard let lock, case .delete(let bypassGovernance) = self else { return false }
        return lock.blocksDeletion(at: date, bypassGovernance: bypassGovernance)
    }

    // MARK: Between nodes

    private static let relocationParameter = "relocation"
    private static let bypassGovernanceParameter = "bypassGovernance"

    /// This removal as query parameters of the internal delete endpoints.
    var internalQuerySuffix: String {
        switch self {
        case .relocation: "&\(Self.relocationParameter)=true"
        case .delete(bypassGovernance: true): "&\(Self.bypassGovernanceParameter)=true"
        case .delete(bypassGovernance: false): ""
        }
    }

    /// Reads `internalQuerySuffix` back. A request without either parameter - one from a node
    /// running a release that predates Object Lock - is a plain delete, so the lock is checked
    /// rather than skipped.
    init(internalQueryOf req: Request) {
        if req.query[Bool.self, at: Self.relocationParameter] == true {
            self = .relocation
        } else {
            self = .delete(
                bypassGovernance: req.query[Bool.self, at: Self.bypassGovernanceParameter] == true)
        }
    }
}

/// A permanent delete refused because the version is under retention or legal hold. S3 answers
/// 403 AccessDenied (verified against the Object Lock user guide); the console gets the same
/// status with `reason`.
struct ObjectLockedError: AbortError, CustomStringConvertible {
    let bucketName: String
    let key: String
    let versionId: String?

    var status: HTTPResponseStatus { .forbidden }
    var reason: String {
        "Version \(versionId ?? "null") of '\(key)' is protected by Object Lock and cannot be deleted."
    }
    var description: String { reason }

    /// How a node answers a peer whose delete it refuses. Distinct from every other failure, so
    /// the coordinator reports it to the client instead of retrying it as a delivery problem.
    static let peerStatus = HTTPResponseStatus.locked
}
