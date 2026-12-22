/**
Copyright 2026 JasminGraph Team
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

#ifndef TEMPORAL_STORE_H
#define TEMPORAL_STORE_H

#include <map>
#include <unordered_map>
#include <functional>
#include <string>
#include <vector>
#include <memory>
#include <mutex>
#include "EdgeLifespanBitmap.h"
#include "PropertyIntervalDictionary.h"
#include "SnapshotManager.h"
#include "TemporalStorePersistence.h"

/**
 * In-memory temporal store for one graph partition. Holds a bitmap per edge
 * (which snapshots it appears in) and value histories for node and edge
 * properties. saveBitmapIndexToDisk() moves the open window to disk and
 * clears it from memory, so queries here only see the unsaved window.
 */
class TemporalStore {
 public:
    struct EdgeKey {
        std::string sourceId;
        std::string destId;

        EdgeKey(const std::string& src, const std::string& dst)
            : sourceId(src), destId(dst) {}

        bool operator<(const EdgeKey& other) const {
            if (sourceId != other.sourceId) return sourceId < other.sourceId;
            return destId < other.destId;
        }

        bool operator==(const EdgeKey& other) const {
            return sourceId == other.sourceId && destId == other.destId;
        }

        struct Hash {
            size_t operator()(const EdgeKey& k) const noexcept {
                size_t h1 = std::hash<std::string>{}(k.sourceId);
                size_t h2 = std::hash<std::string>{}(k.destId);
                return h1 ^ (h2 * 2654435761ULL);  // FNV-inspired mixing
            }
        };

        std::string toString() const {
            return sourceId + "->" + destId;
        }
    };

 private:
    uint32_t graphId_;
    uint32_t partitionId_;

    std::unordered_map<EdgeKey, EdgeLifespanBitmap, EdgeKey::Hash> edgeBitmaps_;
    std::map<std::string, PropertyIntervalDictionary> nodeProperties_;
    std::unordered_map<EdgeKey, PropertyIntervalDictionary, EdgeKey::Hash> edgeProperties_;

    std::unique_ptr<SnapshotManager> snapshotManager_;

    mutable std::mutex mutex_;

    uint64_t totalEdgesTracked_;
    uint64_t totalNodesWithProperties_;

 public:
    // timeThreshold, edgeThreshold and mode configure the SnapshotManager.
    TemporalStore(uint32_t graphId,
                 uint32_t partitionId,
                 uint64_t timeThreshold = 60,
                 uint64_t edgeThreshold = 10000,
                 SnapshotManager::SnapshotMode mode = SnapshotManager::SnapshotMode::HYBRID);

    // Sets the edge's bit for snapshotId. Returns true if the edge was not
    // in memory before.
    bool addEdge(const std::string& sourceId,
                const std::string& destId,
                uint32_t snapshotId);

    // Clears the edge's bit for snapshotId.
    void removeEdge(const std::string& sourceId,
                   const std::string& destId,
                   uint32_t snapshotId);

    // True only if the edge's bit for this exact snapshot is set.
    bool edgeExistsAtSnapshot(const std::string& sourceId,
                             const std::string& destId,
                             uint32_t snapshotId) const;

    void updateNodeProperty(const std::string& nodeId,
                           const std::string& propertyKey,
                           const std::string& propertyValue,
                           uint32_t snapshotId);

    void updateEdgeProperty(const std::string& sourceId,
                           const std::string& destId,
                           const std::string& propertyKey,
                           const std::string& propertyValue,
                           uint32_t snapshotId);

    // Returns "" if the property has no value at that snapshot.
    std::string getNodePropertyAtSnapshot(const std::string& nodeId,
                                         const std::string& propertyKey,
                                         uint32_t snapshotId) const;

    // Returns "" if the property has no value at that snapshot.
    std::string getEdgePropertyAtSnapshot(const std::string& sourceId,
                                         const std::string& destId,
                                         const std::string& propertyKey,
                                         uint32_t snapshotId) const;

    // Edges whose bit for this exact snapshot is set.
    std::vector<EdgeKey> getEdgesAtSnapshot(uint32_t snapshotId) const;

    // Counts triangles among the edges present in this snapshot, by
    // intersecting the Roaring neighbour sets of each edge's endpoints.
    uint64_t countTrianglesAtSnapshot(uint32_t snapshotId) const;

    // countTrianglesAtSnapshot() for every snapshot in [startSnapshot, endSnapshot].
    std::map<uint32_t, uint64_t> countTrianglesInRange(
        uint32_t startSnapshot,
        uint32_t endSnapshot) const;

    bool shouldCreateSnapshot() const;

    // Returns the ID of the snapshot that was closed.
    uint32_t closeCurrentSnapshot();

    // Returns the ID of the new snapshot.
    uint32_t openNewSnapshot();

    uint32_t getCurrentSnapshotId() const;

    struct Stats {
        uint64_t totalEdgesTracked;
        uint64_t totalNodesWithProperties;
        uint32_t currentSnapshotId;
        uint64_t currentSnapshotEdgeCount;
        size_t memoryUsageBytes;
    };

    Stats getStats() const;

    uint32_t getGraphId() const;

    uint32_t getPartitionId() const;

    SnapshotManager* getSnapshotManager();

    /**
     * Writes the in-memory window to graph{G}_part{P}_snap{S}.delta and
     * clears it from memory. On failure the window is put back.
     */
    bool saveBitmapIndexToDisk(const std::string& baseDir,
                               uint32_t closedSnapshotId,
                               uint64_t* savedEdgeCount = nullptr);

    /**
     * Appends one record to graph{G}_part{P}_snapmeta.bin, using the number
     * of edges currently in memory as the total.
     */
    bool appendSnapshotMetaToDisk(const std::string& baseDir,
                                  uint32_t closedSnapshotId,
                                  uint64_t newEdgesInSnapshot = 0);

    /**
     * Appends one record to graph{G}_part{P}_snapmeta.bin with an explicit
     * total. Use this after saveBitmapIndexToDisk(), which empties memory.
     */
    bool appendSnapshotMetaToDisk(const std::string& baseDir,
                                  uint32_t closedSnapshotId,
                                  uint64_t totalEdgesInSnapshot,
                                  uint64_t newEdgesInSnapshot);

    /**
     * Loads a legacy graph{G}_part{P}_bitmaps.ebm file into memory and sets
     * the current snapshot ID from it. Fails if the file's graph or
     * partition ID differs from this store's.
     */
    bool loadBitmapIndexFromDisk(const std::string& filePath);
};
#endif  // TEMPORAL_STORE_H

