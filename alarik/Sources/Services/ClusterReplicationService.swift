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

import struct Foundation.UUID

/// Quorum write coordination for object-data clustering. Called by the coordinator node -
/// whichever node is actually responsible for this object, whether it received the client
/// request directly or via `ObjectRoutingService`'s forward - immediately after its own local
/// write (`ObjectFileHandler`) already succeeded. Fans out to the other responsible nodes
/// concurrently, bounded by `synchronousTimeout` each, and returns as soon as a quorum of total
/// acks (local write + peer acks) is reached - the caller only tells the client "success" after
/// this returns. Every peer that didn't confirm in time (slow, or genuinely down) still gets a
/// durable outbox task, so quorum-based success never permanently strands a replica behind -
/// mirrors `ReplicationService`'s synchronous-attempt-then-async-fallback shape exactly.
enum ClusterReplicationService {
    /// Bounded shorter than `ReplicationService.synchronousTimeout` (20s, for external
    /// targets) - inter-node traffic is expected to be low-latency (same private network), so a
    /// slow peer should fall back to the async outbox sooner rather than holding a client
    /// request open.
    static let synchronousTimeout: Duration = .seconds(10)

    /// How one synchronous delivery attempt ended.
    private enum Delivery {
        case delivered
        /// Slow, unreachable or failing - the outbox retries it.
        case failed
        /// The peer holds the version under an Object Lock that refuses this delete. An answer,
        /// not a delivery problem: retrying it would only repeat the refusal.
        case refusedLocked
    }

    /// Returns whether a peer refused a `.delete` because its copy is under Object Lock (always
    /// `false` for a `.put`); the caller turns that into the client's `AccessDenied`.
    /// `bypassGovernance` is the deleting client's, so each peer applies the same rule to its
    /// own copy as the coordinator did to its.
    ///
    /// `awaitAllPeers` keeps listening past quorum until every peer has answered or failed. A
    /// permanent version delete asks for it: a refusal that arrives after quorum would otherwise
    /// go unheard, and the client would be told a version is gone that a replica still holds
    /// locked. It costs a wait only while a peer is slow or unreachable.
    @discardableResult
    static func replicateWrite(
        app: Application,
        bucketName: String,
        key: String,
        versionId: String?,
        operation: ClusterReplicationTask.Operation,
        peers: [ClusterNodeInfo],
        expectedETag: String? = nil,
        bypassGovernance: Bool = false,
        awaitAllPeers: Bool = false
    ) async -> Bool {
        guard !peers.isEmpty else { return false }

        // -1: the coordinator's own local write (already done before this is called) counts as
        // one ack toward quorum, so only `quorumRemaining` more are needed from `peers`.
        let quorumRemaining = PlacementService.quorumThreshold(replicaCount: peers.count + 1) - 1
        guard quorumRemaining > 0 else {
            // The local write alone already satisfies quorum (e.g. a 1-replica-effective
            // cluster) - still fan out for eventual consistency, but never block the client on
            // it.
            await enqueueOutbox(app: app, nodes: peers, bucketName: bucketName, key: key,
                versionId: versionId, operation: operation, expectedETag: expectedETag,
                bypassGovernance: bypassGovernance)
            return false
        }

        var delivered: Set<UUID> = []
        var refused: Set<UUID> = []
        await withTaskGroup(of: (node: ClusterNodeInfo, delivery: Delivery).self) { group in
            for node in peers {
                group.addTask {
                    let delivery = await attemptImmediateDelivery(
                        app: app, node: node, bucketName: bucketName, key: key,
                        versionId: versionId, operation: operation, expectedETag: expectedETag,
                        bypassGovernance: bypassGovernance)
                    return (node, delivery)
                }
            }
            for await outcome in group {
                switch outcome.delivery {
                case .delivered: delivered.insert(outcome.node.id)
                case .refusedLocked: refused.insert(outcome.node.id)
                case .failed: break
                }
                if !awaitAllPeers, delivered.count >= quorumRemaining { break }
            }
            // Exiting here while some child tasks may still be in flight is safe: without an
            // explicit `group.cancelAll()`, Swift's TaskGroup does NOT cancel stragglers when
            // this closure returns - it only awaits them (structured concurrency guarantees no
            // child outlives the group), letting each straggler's push run to completion in the
            // background. Their eventual outcome doesn't matter either way - any node not
            // captured in `delivered` unconditionally gets an outbox task below, so a straggler
            // that actually succeeds after we stopped listening just means one harmless
            // redundant push later (the receiving side always writes the exact same version, so
            // this is idempotent).
        }

        let undelivered = peers.filter { !delivered.contains($0.id) && !refused.contains($0.id) }
        if !undelivered.isEmpty {
            await enqueueOutbox(
                app: app, nodes: undelivered, bucketName: bucketName, key: key, versionId: versionId,
                operation: operation, expectedETag: expectedETag, bypassGovernance: bypassGovernance)
        }
        return !refused.isEmpty
    }

    /// Runs a local delete then replicates the outcome to `peers` - the sequence
    /// `S3Controller.handleObjectDelete` uses for a client-facing DELETE, and also what a node
    /// runs when it's asked to act as delegate coordinator for a key inside a Multi-Object-Delete
    /// batch that some other node fielded (see `InternalClusterObjectController.handleDelete`'s
    /// `coordinate` mode). Branches on whether the local delete created a delete marker or
    /// removed bytes outright: a freshly minted marker replicates as `.put`, so every peer writes
    /// the exact same marker id this node just minted rather than each minting its own; a true
    /// byte-removal replicates as `.delete`.
    ///
    /// Object Lock: `removal` is checked against this node's own copy first, in the same key
    /// lock that removes it, and throws `ObjectLockedError` before anything is touched or sent.
    /// Each peer then checks its own copy the same way, and a refusal from one of them is
    /// thrown as well - which is what keeps a locked version alive when this node's copy is
    /// missing or behind (a node that just took over the key). Marker creation is never refused.
    static func coordinateDelete(
        app: Application, bucketName: String, key: String, versionId: String?,
        versioningStatus: VersioningStatus, peers: [ClusterNodeInfo], removal: ObjectRemoval
    ) async throws -> S3Service.ObjectDeleteOutcome {
        var bypassGovernance = false
        if case .delete(bypassGovernance: true) = removal { bypassGovernance = true }

        let ecPlacement = await ErasureCodedDeleteCoordinator.ecPlacement(
            app: app, bucketName: bucketName, key: key)

        // A fresh delete marker is a write - erasure-code it like any other write when EC is
        // configured. Scoped to `.enabled` only for now; `.suspended`'s "null"-version-specific
        // semantics stay on the plain path (still fully correct, just not yet EC).
        if versionId == nil, versioningStatus == .enabled, let placement = ecPlacement {
            // Only rank-0 may coordinate an EC marker write: `createDeleteMarker` ->
            // `ErasureCodedWriteCoordinator.write` unconditionally places shard 0 on the running
            // node and hands 1..k+m-1 to peers in order, so running it anywhere but rank-0
            // scrambles placement. Multi-Object-Delete and admin folder-delete reach here via the
            // top-3 `coordinationTarget`, which isn't rank-0-pinned, so a non-rank-0 responsible
            // node must delegate the whole delete to rank-0 rather than mint the marker itself.
            guard let rank0 = placement.responsible.first else {
                throw ClusterProxyError.objectNotFound
            }
            if rank0.id == placement.selfNodeId {
                let marker = try await ErasureCodedDeleteCoordinator.createDeleteMarker(
                    app: app, bucketName: bucketName, key: key,
                    peers: placement.responsible.filter { $0.id != placement.selfNodeId },
                    ecConfig: placement.ecConfig)
                return S3Service.ObjectDeleteOutcome(
                    versionId: marker.versionId, isDeleteMarker: true)
            }
            return try await ClusterReplicationClient.deleteObject(
                app: app, to: rank0, bucketName: bucketName, key: key, versionId: nil,
                coordinate: true, removal: removal)
        }

        // Removing existing bytes (a specific version, or the plain non-versioned path) - detect
        // whether the target is actually EC-encoded (this node holds a shard, or a peer does)
        // before it's gone, since S3Service.deleteObject below would otherwise just remove
        // whichever file exists locally without telling any sibling shard-holders.
        if let placement = ecPlacement,
            await ErasureCodedDeleteCoordinator.targetIsErasureCoded(
                app: app, responsible: placement.responsible, selfNodeId: placement.selfNodeId,
                bucketName: bucketName, key: key, versionId: versionId)
        {
            try await ErasureCodedDeleteCoordinator.removeVersion(
                app: app, bucketName: bucketName, key: key, versionId: versionId,
                responsible: placement.responsible, selfNodeId: placement.selfNodeId,
                removal: removal)
            return S3Service.ObjectDeleteOutcome(versionId: versionId, isDeleteMarker: false)
        }

        // A non-versioned delete names the generation it removes, so a peer that applies it
        // late (or from the outbox) leaves a re-created key alone - see
        // `ClusterReplicationTask.expectedETag`.
        let (outcome, expectedETag) = try await S3Service.offloadBlockingIO(app) {
            let expectedETag =
                versionId == nil && versioningStatus == .disabled
                ? try? ObjectFileHandler.readCurrentObject(bucketName: bucketName, key: key, loadData: false)?.meta.etag
                : nil
            let outcome = try S3Service.deleteObject(
                bucketName: bucketName, key: key, versionId: versionId,
                versioningStatus: versioningStatus, removal: removal)
            return (outcome, expectedETag)
        }
        if outcome.isDeleteMarker {
            await replicateWrite(
                app: app, bucketName: bucketName, key: key, versionId: outcome.versionId,
                operation: .put, peers: peers)
        } else {
            let refusedByPeer = await replicateWrite(
                app: app, bucketName: bucketName, key: key, versionId: versionId,
                operation: .delete, peers: peers, expectedETag: expectedETag,
                bypassGovernance: bypassGovernance, awaitAllPeers: versionId != nil)
            if refusedByPeer {
                throw ObjectLockedError(bucketName: bucketName, key: key, versionId: versionId)
            }
        }
        return outcome
    }

    /// Removes the on-disk directory behind a `folder/` prefix on every node once it holds no
    /// object data. A key maps to a real nested path, so a folder whose last object was deleted
    /// can linger as an empty directory - and the directory-scoped listing reports any
    /// subdirectory as a folder, so it shows as a phantom that no delete could remove (issue
    /// #25). Fans out to ALL active nodes, not just the prefix key's responsible set: shards of
    /// the folder's former children lived wherever placement put them. Best-effort - a node
    /// that's down keeps its directory until the next folder delete reaches it.
    static func pruneEmptyPrefix(app: Application, bucketName: String, prefix: String) async {
        guard prefix.hasSuffix("/") else { return }
        _ = try? await offloadPrune(app: app, bucketName: bucketName, prefix: prefix)

        guard let config = app.storage[ClusterConfigurationKey.self] else { return }
        let peers = await ClusterNodeCache.shared.activeNodes().filter { $0.id != config.nodeId }
        await withTaskGroup(of: Void.self) { group in
            for peer in peers {
                group.addTask {
                    do {
                        try await ClusterReplicationClient.pruneEmptyPrefix(
                            app: app, to: peer, bucketName: bucketName, prefix: prefix)
                    } catch {
                        app.logger.warning(
                            "Folder prune of '\(prefix)' in '\(bucketName)' failed on node \(peer.id): \(error)")
                    }
                }
            }
        }
    }

    private static func offloadPrune(app: Application, bucketName: String, prefix: String) async throws {
        try await app.threadPool.runIfActive {
            ObjectFileHandler.removeEmptyPrefixDirectory(bucketName: bucketName, prefix: prefix)
        }
    }

    /// Pushes an object this node just wrote locally out to every node that's actually
    /// responsible for it, for the rare write path that can't determine its destination key (and
    /// therefore routing) until *after* the request body is already consumed - the admin
    /// console's upload endpoint can't know the key until it's decoded the multipart form body
    /// looking for the filename, by which point forwarding the original request is no longer
    /// possible. Unlike `replicateWrite`, this node's local write does NOT count toward quorum
    /// (it isn't one of `responsible`'s real replicas), so every one of `responsible` needs its
    /// own ack, not `responsible.count - 1`.
    ///
    /// Returns `true` once a quorum of `responsible` nodes durably hold the exact version
    /// (synchronously delivered, with any remainder guaranteed by the outbox) - the signal the
    /// caller uses to decide it's now safe to reclaim its own stray local copy, since the object
    /// is durable on the nodes that actually own it. Returns `false` when quorum couldn't be
    /// reached synchronously (peers slow/down); the caller must then keep its local copy as the
    /// durability backstop until the outbox catches the responsible nodes up.
    @discardableResult
    static func pushToResponsibleNodes(
        app: Application, bucketName: String, key: String, versionId: String?,
        responsible: [ClusterNodeInfo]
    ) async -> Bool {
        guard !responsible.isEmpty else { return false }
        let quorum = PlacementService.quorumThreshold(replicaCount: responsible.count)

        var delivered: Set<UUID> = []
        await withTaskGroup(of: (node: ClusterNodeInfo, delivered: Bool).self) { group in
            for node in responsible {
                group.addTask {
                    let delivery = await attemptImmediateDelivery(
                        app: app, node: node, bucketName: bucketName, key: key,
                        versionId: versionId, operation: .put)
                    return (node, delivery == .delivered)
                }
            }
            for await outcome in group {
                if outcome.delivered { delivered.insert(outcome.node.id) }
                if delivered.count >= quorum { break }
            }
        }

        let undelivered = responsible.filter { !delivered.contains($0.id) }
        if !undelivered.isEmpty {
            await enqueueOutbox(
                app: app, nodes: undelivered, bucketName: bucketName, key: key,
                versionId: versionId, operation: .put)
        }
        return delivered.count >= quorum
    }

    /// Deletes `key` correctly regardless of whether this node is one of its responsible nodes -
    /// coordinates locally via `coordinateDelete` when it is, otherwise delegates to one of the
    /// actual responsible peers over the internal, secret-only replication protocol (trying each
    /// in turn until one succeeds). This is the shared logic behind both
    /// `S3Controller.handleDeleteObjects`'s per-key Multi-Object-Delete routing and the admin
    /// console's folder/prefix delete - any handler that already authenticated the caller once
    /// for a whole batch/request and needs to delete a key it may not itself be responsible for,
    /// without requiring a second per-key client signature.
    ///
    /// `bypassGovernance` defaults to off: the console, lifecycle and bucket deletion never
    /// override a retention, only an S3 client that asks for it does.
    static func deleteObjectClusterWide(
        req: Request, bucketName: String, key: String, versionId: String?,
        versioningStatus: VersioningStatus, bypassGovernance: Bool = false
    ) async throws -> S3Service.ObjectDeleteOutcome {
        let removal = ObjectRemoval.delete(bypassGovernance: bypassGovernance)
        let (isLocal, peers, responsible) = await ObjectRoutingService.coordinationTarget(
            req: req, bucketName: bucketName, key: key)
        let coordinateLocally = {
            try await coordinateDelete(
                app: req.application, bucketName: bucketName, key: key, versionId: versionId,
                versioningStatus: versioningStatus, peers: peers, removal: removal)
        }

        // Removing a version is coordinated by the key's primary whenever it can be reached:
        // Object Lock changes are coordinated there too (`S3Controller.handleObjectPut`), so
        // its copy carries the newest lock state and its answer is the authoritative one.
        // Another responsible node only steps in when the primary does not answer - safe,
        // since every node still checks its own copy before giving it up.
        let selfNodeId = req.application.storage[ClusterConfigurationKey.self]?.nodeId
        let isPrimary = responsible.isEmpty || responsible.first?.id == selfNodeId
        if isLocal, versionId == nil || isPrimary {
            return try await coordinateLocally()
        }

        var lastError: any Error = ClusterProxyError.objectNotFound
        for node in isLocal ? Array(responsible.prefix(1)) : responsible {
            do {
                return try await ClusterReplicationClient.deleteObject(
                    app: req.application, to: node, bucketName: bucketName, key: key,
                    versionId: versionId, coordinate: true, removal: removal)
            } catch let locked as ObjectLockedError {
                // The version is locked: that is the answer. Asking the next node to coordinate
                // instead would be shopping for one that has not heard of the lock yet.
                throw locked
            } catch {
                lastError = error
                continue
            }
        }
        if isLocal {
            return try await coordinateLocally()
        }
        throw lastError
    }

    private static func enqueueOutbox(
        app: Application, nodes: [ClusterNodeInfo], bucketName: String, key: String,
        versionId: String?, operation: ClusterReplicationTask.Operation, expectedETag: String? = nil,
        bypassGovernance: Bool = false
    ) async {
        guard let selfNodeId = app.storage[ClusterConfigurationKey.self]?.nodeId else { return }
        for node in nodes {
            let task = ClusterReplicationTask(
                bucketName: bucketName, key: key, versionId: versionId, operation: operation,
                targetNodeId: node.id, reason: .write, ownerNodeId: selfNodeId,
                expectedETag: expectedETag, bypassGovernance: bypassGovernance ? true : nil)
            await OutboxMailbox.enqueue(
                app: app, collection: OutboxCollections.clusterReplicationTasks, row: task)
        }
        ClusterReplicationDispatcher.shared.wake()
    }

    private static func attemptImmediateDelivery(
        app: Application, node: ClusterNodeInfo, bucketName: String, key: String,
        versionId: String?, operation: ClusterReplicationTask.Operation, expectedETag: String? = nil,
        bypassGovernance: Bool = false
    ) async -> Delivery {
        do {
            try await withTimeout(synchronousTimeout) {
                switch operation {
                case .put:
                    try await ClusterReplicationClient.pushObject(
                        app: app, to: node, bucketName: bucketName, key: key, versionId: versionId
                    )
                case .delete:
                    try await ClusterReplicationClient.deleteObject(
                        app: app, to: node, bucketName: bucketName, key: key,
                        versionId: versionId, expectedETag: expectedETag,
                        removal: .delete(bypassGovernance: bypassGovernance))
                }
            }
            return .delivered
        } catch is ObjectLockedError {
            app.logger.notice(
                "Node \(node.id) refused to delete version \(versionId ?? "null") of '\(key)': its copy is protected by Object Lock"
            )
            return .refusedLocked
        } catch {
            app.logger.warning(
                "Synchronous cluster replication of '\(key)' to node \(node.id) failed or timed out - falling back to async retry: \(error)"
            )
            return .failed
        }
    }

    /// Not private: `ErasureCodedWriteCoordinator` reuses this exact bounded-attempt shape for
    /// per-shard pushes, rather than duplicating it.
    static func withTimeout<T: Sendable>(
        _ timeout: Duration,
        operation: @escaping @Sendable () async throws -> T
    ) async throws -> T {
        try await withThrowingTaskGroup(of: T.self) { group in
            group.addTask { try await operation() }
            group.addTask {
                try await Task.sleep(for: timeout)
                throw ClusterReplicationTimeoutError.timedOut
            }
            defer { group.cancelAll() }
            guard let result = try await group.next() else {
                throw ClusterReplicationTimeoutError.timedOut
            }
            return result
        }
    }
}

enum ClusterReplicationTimeoutError: Error, CustomStringConvertible {
    case timedOut
    var description: String { "Synchronous cluster replication attempt timed out" }
}
