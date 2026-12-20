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

/// Per-bucket Object Lock configuration, consulted by every write for the bucket's default
/// retention. A bucket known to have no Object Lock is cached as such (`.disabled`), so the
/// common case never re-reads the store.
///
/// Only the write path depends on this. Deletes never consult it: they are refused by the lock
/// state stored with the version itself (`ObjectRemoval`), so a stale entry here can at worst
/// leave a new version without the bucket's default retention, never release an existing one.
final actor BucketObjectLockCache: StoreBackedCache {
    public static let shared = BucketObjectLockCache()

    /// A bucket's standing: `configuration` is nil when Object Lock is not enabled.
    struct Entry: Sendable, Equatable {
        let configuration: ObjectLockConfiguration?

        static let disabled = Entry(configuration: nil)
    }

    private var map: [String: Entry] = [:]

    func setConfiguration(for bucketName: String, configuration: ObjectLockConfiguration?) {
        map[bucketName] = Entry(configuration: configuration)
        missLedger.clear(bucketName)
    }

    func removeBucket(_ bucketName: String) {
        map.removeValue(forKey: bucketName)
    }

    func getMap() -> [String: Entry] {
        map
    }

    // MARK: - StoreBackedCache

    var missLedger = CacheMissLedger<String>()

    func cachedValue(for key: String) -> Entry? { map[key] }

    func absorb(_ value: Entry, for key: String) { map[key] = value }

    /// nil only when the bucket itself is gone; a bucket without Object Lock is a real answer.
    func loadFromStore(app: Application, key: String) async throws -> Entry? {
        guard let bucket = try await Bucket.find(app: app, name: key) else { return nil }
        await LoadCacheLifecycle.seedBucketCaches(from: bucket, logger: app.logger)
        return Entry(configuration: bucket.objectLock)
    }

    /// The bucket's Object Lock configuration, or nil when it has none (or does not exist).
    func resolvedConfiguration(app: Application, bucket: String) async -> ObjectLockConfiguration? {
        await resolve(app: app, key: bucket)?.configuration
    }
}
