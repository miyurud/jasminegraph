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

#include "TemporalStore.h"

TemporalStore::TemporalStore(uint32_t graphId,
             uint32_t partitionId,
             uint64_t timeThreshold,
             uint64_t edgeThreshold,
             SnapshotManager::SnapshotMode mode)
    : graphId_(graphId),
      partitionId_(partitionId),
      totalEdgesTracked_(0),
      totalNodesWithProperties_(0) {
    snapshotManager_ = std::make_unique<SnapshotManager>(
        graphId, partitionId, timeThreshold, edgeThreshold, mode);
}

bool TemporalStore::addEdge(const std::string& sourceId,
            const std::string& destId,
            uint32_t snapshotId) {
    bool inserted = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);

        auto emplaceResult = edgeBitmaps_.try_emplace(EdgeKey(sourceId, destId));
        inserted = emplaceResult.second;
        emplaceResult.first->second.setBit(snapshotId, true);
        if (inserted) {
            totalEdgesTracked_++;
        }
    }

    // Keep counter update outside the store mutex to reduce lock hold time.
    snapshotManager_->recordEdge();
    return inserted;
}

void TemporalStore::removeEdge(const std::string& sourceId,
               const std::string& destId,
               uint32_t snapshotId) {
    std::lock_guard<std::mutex> lock(mutex_);

    EdgeKey key(sourceId, destId);
    auto it = edgeBitmaps_.find(key);
    if (it != edgeBitmaps_.end()) {
        it->second.setBit(snapshotId, false);
    }
}

bool TemporalStore::edgeExistsAtSnapshot(const std::string& sourceId,
                         const std::string& destId,
                         uint32_t snapshotId) const {
    std::lock_guard<std::mutex> lock(mutex_);

    EdgeKey key(sourceId, destId);
    auto it = edgeBitmaps_.find(key);
    if (it != edgeBitmaps_.end()) {
        // Window semantics: edge must be present in this exact snapshot.
        return it->second.getBit(snapshotId);
    }
    return false;
}

void TemporalStore::updateNodeProperty(const std::string& nodeId,
                       const std::string& propertyKey,
                       const std::string& propertyValue,
                       uint32_t snapshotId) {
    std::lock_guard<std::mutex> lock(mutex_);

    auto& propDict = nodeProperties_[nodeId];
    propDict.addOrUpdateProperty(propertyKey, propertyValue, snapshotId);

    if (nodeProperties_.size() > totalNodesWithProperties_) {
        totalNodesWithProperties_ = nodeProperties_.size();
    }
}

void TemporalStore::updateEdgeProperty(const std::string& sourceId,
                       const std::string& destId,
                       const std::string& propertyKey,
                       const std::string& propertyValue,
                       uint32_t snapshotId) {
    std::lock_guard<std::mutex> lock(mutex_);

    EdgeKey key(sourceId, destId);
    auto& propDict = edgeProperties_[key];
    propDict.addOrUpdateProperty(propertyKey, propertyValue, snapshotId);
}

std::string TemporalStore::getNodePropertyAtSnapshot(const std::string& nodeId,
                                     const std::string& propertyKey,
                                     uint32_t snapshotId) const {
    std::lock_guard<std::mutex> lock(mutex_);

    auto it = nodeProperties_.find(nodeId);
    if (it != nodeProperties_.end()) {
        return it->second.getValueAtSnapshot(propertyKey, snapshotId);
    }
    return "";
}

std::string TemporalStore::getEdgePropertyAtSnapshot(const std::string& sourceId,
                                     const std::string& destId,
                                     const std::string& propertyKey,
                                     uint32_t snapshotId) const {
    std::lock_guard<std::mutex> lock(mutex_);

    EdgeKey key(sourceId, destId);
    auto it = edgeProperties_.find(key);
    if (it != edgeProperties_.end()) {
        return it->second.getValueAtSnapshot(propertyKey, snapshotId);
    }
    return "";
}

std::vector<TemporalStore::EdgeKey> TemporalStore::getEdgesAtSnapshot(uint32_t snapshotId) const {
    std::lock_guard<std::mutex> lock(mutex_);

    std::vector<EdgeKey> edges;
    for (const auto& [key, bitmap] : edgeBitmaps_) {
        if (bitmap.getBit(snapshotId)) {
            edges.push_back(key);
        }
    }
    return edges;
}

uint64_t TemporalStore::countTrianglesAtSnapshot(uint32_t snapshotId) const {
    std::lock_guard<std::mutex> lock(mutex_);

    // Step 1: Create bidirectional mapping: string nodeId ↔ uint32_t index
    std::map<std::string, uint32_t> nodeToIndex;
    std::vector<std::string> indexToNode;
    uint32_t nextIndex = 0;

    // Collect all edges at this snapshot and build node index
    std::vector<EdgeKey> edges;
    for (const auto& [key, bitmap] : edgeBitmaps_) {
        if (bitmap.getBit(snapshotId)) {
            edges.push_back(key);

            if (nodeToIndex.find(key.sourceId) == nodeToIndex.end()) {
                nodeToIndex[key.sourceId] = nextIndex++;
                indexToNode.push_back(key.sourceId);
            }
            if (nodeToIndex.find(key.destId) == nodeToIndex.end()) {
                nodeToIndex[key.destId] = nextIndex++;
                indexToNode.push_back(key.destId);
            }
        }
    }

    if (edges.empty()) return 0;

    // Step 2: Build adjacency using Roaring bitmaps with integer node indices
    std::map<uint32_t, roaring_bitmap_t*> neighbors;
    for (uint32_t i = 0; i < nextIndex; i++) {
        neighbors[i] = roaring_bitmap_create();
    }

    for (const auto& edge : edges) {
        uint32_t u = nodeToIndex[edge.sourceId];
        uint32_t v = nodeToIndex[edge.destId];

        // Undirected graph: add both directions
        roaring_bitmap_add(neighbors[u], v);
        roaring_bitmap_add(neighbors[v], u);
    }

    // Step 3: Count triangles using SIMD-optimized bitmap intersection
    uint64_t triangleCount = 0;

    for (const auto& edge : edges) {
        uint32_t u = nodeToIndex[edge.sourceId];
        uint32_t v = nodeToIndex[edge.destId];

        if (u > v) continue;  // Process each edge only once

        // Compute intersection: neighbors(u) ∩ neighbors(v)
        // roaring_bitmap_and() uses AVX2 SIMD instructions for parallel processing:
        //   vmovdqa ymm0, [u_bitmap]  ; Load 256 bits
        //   vpand ymm0, ymm0, [v_bitmap]  ; Parallel AND
        roaring_bitmap_t* intersection = roaring_bitmap_and(neighbors[u], neighbors[v]);

        // Cardinality = number of common neighbors = triangles containing edge (u,v)
        triangleCount += roaring_bitmap_get_cardinality(intersection);

        roaring_bitmap_free(intersection);
    }

    // Cleanup
    for (auto& [idx, bitmap] : neighbors) {
        roaring_bitmap_free(bitmap);
    }

    // Each triangle counted 3 times (once per edge), divide by 3
    return triangleCount / 3;
}

std::map<uint32_t, uint64_t> TemporalStore::countTrianglesInRange(
    uint32_t startSnapshot,
    uint32_t endSnapshot) const {
    std::map<uint32_t, uint64_t> results;

    // For each snapshot in range, count triangles
    for (uint32_t snapId = startSnapshot; snapId <= endSnapshot; ++snapId) {
        results[snapId] = countTrianglesAtSnapshot(snapId);
    }

    return results;
}

bool TemporalStore::shouldCreateSnapshot() const {
    return snapshotManager_->shouldCreateSnapshot();
}

uint32_t TemporalStore::closeCurrentSnapshot() {
    return snapshotManager_->closeCurrentSnapshot();
}

uint32_t TemporalStore::openNewSnapshot() {
    std::lock_guard<std::mutex> lock(mutex_);

    uint32_t newSnapshotId = snapshotManager_->openNewSnapshot();

    return newSnapshotId;
}

uint32_t TemporalStore::getCurrentSnapshotId() const {
    return snapshotManager_->getCurrentSnapshotId();
}

TemporalStore::Stats TemporalStore::getStats() const {
    std::lock_guard<std::mutex> lock(mutex_);

    Stats stats;
    stats.totalEdgesTracked = totalEdgesTracked_;
    stats.totalNodesWithProperties = totalNodesWithProperties_;
    stats.currentSnapshotId = snapshotManager_->getCurrentSnapshotId();
    stats.currentSnapshotEdgeCount = snapshotManager_->getCurrentEdgeCount();

    // Estimate memory usage
    stats.memoryUsageBytes = 0;
    for (const auto& [key, bitmap] : edgeBitmaps_) {
        stats.memoryUsageBytes += bitmap.getSizeBytes();
        stats.memoryUsageBytes += key.sourceId.size() + key.destId.size();
    }

    return stats;
}

uint32_t TemporalStore::getGraphId() const {
    return graphId_;
}

uint32_t TemporalStore::getPartitionId() const {
    return partitionId_;
}

SnapshotManager* TemporalStore::getSnapshotManager() {
    return snapshotManager_.get();
}

bool TemporalStore::saveBitmapIndexToDisk(const std::string& baseDir,
                           uint32_t closedSnapshotId,
                           uint64_t* savedEdgeCount) {
    // Move the current window out in O(1) under lock, then persist outside the lock.
    decltype(edgeBitmaps_) windowBitmaps;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        windowBitmaps.swap(edgeBitmaps_);
        totalEdgesTracked_ = 0;
    }

    bool saved = TemporalStorePersistence::appendBitmapDeltaWindow(
        baseDir, graphId_, partitionId_, closedSnapshotId, windowBitmaps, savedEdgeCount);

    if (!saved) {
        // Restore data on failure to avoid dropping the in-memory window.
        std::lock_guard<std::mutex> lock(mutex_);
        edgeBitmaps_.insert(windowBitmaps.begin(), windowBitmaps.end());
        totalEdgesTracked_ = edgeBitmaps_.size();
        return false;
    }
    return true;
}

bool TemporalStore::appendSnapshotMetaToDisk(const std::string& baseDir,
                              uint32_t closedSnapshotId,
                              uint64_t newEdgesInSnapshot) {
    uint64_t totalEdges;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        totalEdges = edgeBitmaps_.size();
    }
    std::string metaPath = TemporalStorePersistence::generateMetaFilePath(
        baseDir, graphId_, partitionId_);
    return TemporalStorePersistence::appendSnapshotMeta(
        metaPath, graphId_, partitionId_,
        closedSnapshotId, totalEdges, newEdgesInSnapshot);
}

bool TemporalStore::appendSnapshotMetaToDisk(const std::string& baseDir,
                              uint32_t closedSnapshotId,
                              uint64_t totalEdgesInSnapshot,
                              uint64_t newEdgesInSnapshot) {
    std::string metaPath = TemporalStorePersistence::generateMetaFilePath(
        baseDir, graphId_, partitionId_);
    return TemporalStorePersistence::appendSnapshotMeta(
        metaPath, graphId_, partitionId_,
        closedSnapshotId, totalEdgesInSnapshot, newEdgesInSnapshot);
}

bool TemporalStore::loadBitmapIndexFromDisk(const std::string& filePath) {
    uint32_t graphId, partitionId, latestSnapshotId;
    std::unordered_map<EdgeKey, EdgeLifespanBitmap, EdgeKey::Hash> edgeBitmaps;

    bool success = TemporalStorePersistence::loadBitmapIndex(
        filePath, graphId, partitionId, latestSnapshotId, edgeBitmaps);
    if (!success) return false;
    if (graphId != graphId_ || partitionId != partitionId_) return false;

    std::lock_guard<std::mutex> lock(mutex_);
    edgeBitmaps_        = std::move(edgeBitmaps);
    totalEdgesTracked_  = edgeBitmaps_.size();
    snapshotManager_->setCurrentSnapshotId(latestSnapshotId);
    return true;
}
