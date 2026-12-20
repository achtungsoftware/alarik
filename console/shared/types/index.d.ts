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

declare global {
    // Cluster-wide capacity and usage (the admin dashboard's `/admin/storage`).
    export interface SystemStorageStats {
        totalBytes: number;
        availableBytes: number;
        usedBytes: number;
        alarikUsedBytes: number;
        bucketCount: number;
        userCount: number;
    }

    export interface MetricsMinuteBucket {
        // ISO string or unix seconds, depending on the server's date encoder
        timestamp: string | number;
        bytesIn: number;
        bytesOut: number;
        requests: number;
        errors: number;
        cpuPercent?: number;
        memoryBytes?: number;
    }

    export interface SystemStats {
        metrics: {
            uptimeSeconds: number;
            totalBytesIn: number;
            totalBytesOut: number;
            totalRequests: number;
            totalErrors: number;
            processCPUPercent?: number;
            systemCPUPercent?: number;
            processMemoryBytes?: number;
            systemMemoryTotalBytes?: number;
            systemMemoryAvailableBytes?: number;
            loadAverage1?: number;
            loadAverage5?: number;
            loadAverage15?: number;
            coreCount: number;
            history: MetricsMinuteBucket[];
        };
        accessKeyCount: number;
        sharedLinkCount: number;
        oidcProviderCount: number;
        multipartUploadCount: number;
        // null when this node isn't part of a cluster.
        clusterNode: { nodeId: string; address: string } | null;
    }

    export interface NotificationRule {
        id: string;
        url: string;
        secret?: string;
        events: string[];
        prefix?: string;
        suffix?: string;
        enabled: boolean;
    }

    export interface ReplicationTarget {
        id: string;
        endpoint: string;
        targetBucket: string;
        accessKeyId: string;
        secretAccessKey: string;
        region: string;
        enabled: boolean;
    }

    export interface ReplicationRule {
        id: string;
        targetId: string;
        prefix?: string;
        replicateDeletes: boolean;
        replicateExisting: boolean;
        synchronous: boolean;
        enabled: boolean;
    }

    export interface ReplicationTask {
        id: string;
        ruleId: string;
        targetId: string;
        endpoint: string;
        key: string;
        versionId?: string;
        operation: "put" | "delete";
        state: "pending" | "failed";
        attempts: number;
        nextAttemptAt: string;
        lastError?: string;
        createdAt: string;
    }

    export interface Bucket {
        id?: string;
        name: string;
        creationDate: string;
        versioningStatus: string;
        // S3 Object Lock. Once on it stays on, and versioning with it.
        objectLockEnabled?: boolean;
        policy?: string;
        // Only present on the admin bucket list (GET /api/v1/admin/buckets) - the regular
        // per-user bucket list never returns ownership info.
        user?: User;
    }

    // LifecycleRule - `/api/v1/buckets/:name/lifecycle`
    export interface LifecycleRule {
        id: string;
        enabled: boolean;
        prefix: string;
        expirationDays?: number | null;
        noncurrentVersionExpirationDays?: number | null;
        abortIncompleteMultipartUploadDays?: number | null;
    }

    // CORSRule - `/api/v1/buckets/:name/cors`
    export interface CORSRule {
        id?: string | null;
        allowedOrigins: string[];
        allowedMethods: string[];
        allowedHeaders: string[];
        exposeHeaders: string[];
        maxAgeSeconds?: number | null;
    }

    // `POST /api/v1/objects/copy`: copy, move/rename (deleteSource) and version restore
    // (sourceVersionId onto the same key).
    export interface ObjectCopyRequest {
        sourceBucket: string;
        sourceKey: string;
        sourceVersionId?: string;
        destinationBucket: string;
        destinationKey: string;
        deleteSource?: boolean;
    }

    // ObjectMeta.ResponseDTO
    // `POST /api/v1/objects/download-ticket`: a signed, short-lived URL credential the browser
    // redeems itself at `GET /api/v1/objects/download?ticket=...`.
    export interface DownloadTicket {
        ticket: string;
        expiresAt: string;
    }

    export interface BrowserItem {
        key: string;
        size: number;
        contentType: string;
        etag: string;
        lastModified: string;
        isFolder: boolean;
        isBucket?: boolean;
        versionId?: string;
        isLatest?: boolean;
        isDeleteMarker?: boolean;
        // S3 Object Lock state of this version, when it has one.
        retentionMode?: "GOVERNANCE" | "COMPLIANCE";
        retainUntil?: string;
        legalHold?: boolean;
    }

    export interface AccessKey {
        id: string;
        accessKey: string;
        description?: string;
        createdAt: string;
        expirationDate?: string;
    }

    export interface SharedLink {
        id: string;
        bucketName: string;
        key: string;
        url: string;
        expiresAt?: string;
        createdAt: string;
    }

    export interface User {
        id: string;
        name: string;
        username: string;
        isAdmin: boolean;
    }

    export interface OIDCProvider {
        id: string;
        name: string;
        issuerURL: string;
        clientId: string;
        enabled: boolean;
    }

    export interface ClusterNode {
        id: string;
        address: string;
        status: "active" | "draining" | "removed";
        joinedAt: string;
        lastHeartbeatAt: string;
        isHealthy: boolean;
        totalBytes: number | null;
        availableBytes: number | null;
        isNearFull: boolean;
    }

    export interface ClusterRebalanceStatus {
        pendingCount: number;
        failedCount: number;
        pendingByReason: Record<string, number>;
        replicationFactor: number;
    }

    export interface ClusterPlacementEntry {
        key: string;
        nodeIds: string[];
        size: number;
    }

    export interface ClusterNodeStorage {
        nodeId: string;
        sizeBytes: number;
        objectCount: number;
    }

    export interface ClusterReplicationTaskDetail {
        id: string;
        bucketName: string;
        key: string;
        operation: string;
        targetNodeId: string;
        reason: string;
        attempts: number;
        nextAttemptAt: string;
        state: "pending" | "failed";
        lastError: string | null;
    }

    export interface ClusterErasureCodingStatus {
        enabled: boolean;
        dataShards: number;
        parityShards: number;
        totalShards: number;
        quorumThreshold: number;
        pendingCount: number;
        failedCount: number;
        pendingReconstructCount: number;
        pendingByReason: Record<string, number>;
    }

    export interface ClusterErasureCodedTaskDetail {
        id: string;
        bucketName: string;
        key: string;
        versionId: string | null;
        shardIndex: number;
        operation: string;
        targetNodeId: string;
        reason: string;
        attempts: number;
        nextAttemptAt: string;
        state: "pending" | "failed";
        lastError: string | null;
    }

    // Fluent Page
    export interface Page<T> {
        items: T[];
        metadata: {
            page: number;
            per: number;
            total: number;
        };
    }

    // Marker-addressed page (server `CursorPage`): pass `nextMarker` back as `marker` to continue.
    export interface CursorPage<T> {
        items: T[];
        nextMarker: string | null;
        isTruncated: boolean;
    }

    // Size/object-count figure for a bucket or folder (server `StorageStatsService.Stats`).
    export interface StorageStats {
        sizeBytes: number;
        objectCount: number;
        computedAt: string;
    }
}
