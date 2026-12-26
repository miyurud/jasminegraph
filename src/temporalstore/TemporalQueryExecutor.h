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

#ifndef TEMPORAL_QUERY_EXECUTOR_H
#define TEMPORAL_QUERY_EXECUTOR_H

#include <string>
#include <vector>
#include <map>
#include <set>
#include <memory>
#include <functional>
#include "TemporalStore.h"
#include "TemporalStorePersistence.h"

/**
 * Temporal queries over a TemporalStore's in-memory data. Snapshot ranges
 * are inclusive. persistenceDir and the snapshot cache are stored but not
 * used yet.
 */
class TemporalQueryExecutor {
 public:
    enum class ResultType {
        EDGE_LIST,
        NODE_LIST,
        PROPERTY_VALUE,
        TIMELINE,
        AGGREGATE
    };

    // Only the fields matching `type` are filled.
    struct QueryResult {
        ResultType type;

        std::vector<std::pair<std::string, std::string>> edges;

        std::vector<std::string> nodes;

        std::map<std::string, std::string> properties;

        // snapshot -> edges
        std::map<uint32_t, std::vector<std::pair<std::string, std::string>>> timeline;

        std::map<std::string, double> aggregates;

        uint32_t snapshotId;
        size_t resultCount;
        double executionTimeMs;
    };

    enum class QueryType {
        POINT_IN_TIME,
        TIME_RANGE,
        PATTERN_MATCH,
        AGGREGATION
    };

 private:
    std::shared_ptr<TemporalStore> store_;
    std::string persistenceDir_;

    std::map<uint32_t, std::shared_ptr<TemporalStore>> snapshotCache_;
    size_t maxCacheSize_;

 public:
    explicit TemporalQueryExecutor(std::shared_ptr<TemporalStore> store,
                                  const std::string& persistenceDir = "",
                                  size_t maxCacheSize = 10);

    QueryResult getEdgesAtSnapshot(uint32_t snapshotId);

    bool edgeExistsAtSnapshot(const std::string& sourceId,
                             const std::string& destId,
                             uint32_t snapshotId);

    // Node property; returns "" if it has no value at that snapshot.
    std::string getPropertyAtSnapshot(const std::string& nodeId,
                                     const std::string& propertyName,
                                     uint32_t snapshotId);

    // Timeline of the snapshots in the range where the edge exists.
    QueryResult trackEdgeEvolution(const std::string& sourceId,
                                   const std::string& destId,
                                   uint32_t startSnapshot,
                                   uint32_t endSnapshot);

    // snapshot -> node property value.
    std::map<uint32_t, std::string> trackPropertyEvolution(const std::string& nodeId,
                                                           const std::string& propertyName,
                                                           uint32_t startSnapshot,
                                                           uint32_t endSnapshot);

    // Unique edges present in at least one snapshot of the range.
    QueryResult getEdgesInTimeRange(uint32_t startSnapshot, uint32_t endSnapshot);

    // snapshot -> edge count.
    std::map<uint32_t, size_t> countEdgesOverTime(uint32_t startSnapshot, uint32_t endSnapshot);

    // Checks snapshots 0 .. maxSnapshots-1. Returns (snapshot, true) where the
    // edge appears and (snapshot, false) where it disappears.
    std::vector<std::pair<uint32_t, bool>> findEdgeTransitions(const std::string& sourceId,
                                                               const std::string& destId,
                                                               uint32_t maxSnapshots);

    // direction is "out", "in" or "both".
    std::vector<std::string> getNeighborsAtSnapshot(const std::string& nodeId,
                                                    uint32_t snapshotId,
                                                    const std::string& direction = "out");

    // snapshot -> getNeighborsAtSnapshot(nodeId, snapshot, "both").size().
    std::map<uint32_t, size_t> computeTemporalDegree(const std::string& nodeId,
                                                     uint32_t startSnapshot,
                                                     uint32_t endSnapshot);

    // Checks snapshots 0 .. maxSnapshots-1 for nodeId.propertyName == targetValue.
    std::vector<uint32_t> findSnapshotsWithPropertyValue(const std::string& nodeId,
                                                         const std::string& propertyName,
                                                         const std::string& targetValue,
                                                         uint32_t maxSnapshots);

    void clearCache();

    struct CacheStats {
        size_t size;
        size_t maxSize;
        size_t hits;
        size_t misses;
    };

    // hits and misses are not tracked yet and are always 0.
    CacheStats getCacheStats() const;

    QueryResult aggregateEdgeStats(uint32_t startSnapshot, uint32_t endSnapshot);
};

#endif  // TEMPORAL_QUERY_EXECUTOR_H
