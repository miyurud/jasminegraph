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

#include "TemporalQueryExecutor.h"

TemporalQueryExecutor::TemporalQueryExecutor(std::shared_ptr<TemporalStore> store,
                              const std::string& persistenceDir,
                              size_t maxCacheSize)
    : store_(store), persistenceDir_(persistenceDir), maxCacheSize_(maxCacheSize) {}

TemporalQueryExecutor::QueryResult TemporalQueryExecutor::getEdgesAtSnapshot(uint32_t snapshotId) {
    auto start = std::chrono::high_resolution_clock::now();

    QueryResult result;
    result.type = ResultType::EDGE_LIST;
    result.snapshotId = snapshotId;

    // Get edges from current store
    auto edges = store_->getEdgesAtSnapshot(snapshotId);
    for (const auto& edge : edges) {
        result.edges.push_back({edge.sourceId, edge.destId});
    }

    result.resultCount = result.edges.size();

    auto end = std::chrono::high_resolution_clock::now();
    result.executionTimeMs = std::chrono::duration<double, std::milli>(end - start).count();

    return result;
}

bool TemporalQueryExecutor::edgeExistsAtSnapshot(const std::string& sourceId,
                         const std::string& destId,
                         uint32_t snapshotId) {
    return store_->edgeExistsAtSnapshot(sourceId, destId, snapshotId);
}

std::string TemporalQueryExecutor::getPropertyAtSnapshot(const std::string& nodeId,
                                 const std::string& propertyName,
                                 uint32_t snapshotId) {
    return store_->getNodePropertyAtSnapshot(nodeId, propertyName, snapshotId);
}

TemporalQueryExecutor::QueryResult TemporalQueryExecutor::trackEdgeEvolution(const std::string& sourceId,
                               const std::string& destId,
                               uint32_t startSnapshot,
                               uint32_t endSnapshot) {
    auto start = std::chrono::high_resolution_clock::now();

    QueryResult result;
    result.type = ResultType::TIMELINE;

    for (uint32_t snap = startSnapshot; snap <= endSnapshot; ++snap) {
        if (store_->edgeExistsAtSnapshot(sourceId, destId, snap)) {
            result.timeline[snap].push_back({sourceId, destId});
        }
    }

    result.resultCount = result.timeline.size();

    auto end = std::chrono::high_resolution_clock::now();
    result.executionTimeMs = std::chrono::duration<double, std::milli>(end - start).count();

    return result;
}

std::map<uint32_t, std::string> TemporalQueryExecutor::trackPropertyEvolution(const std::string& nodeId,
                                                       const std::string& propertyName,
                                                       uint32_t startSnapshot,
                                                       uint32_t endSnapshot) {
    std::map<uint32_t, std::string> evolution;

    for (uint32_t snap = startSnapshot; snap <= endSnapshot; ++snap) {
        std::string value = store_->getNodePropertyAtSnapshot(nodeId, propertyName, snap);
        if (!value.empty()) {
            evolution[snap] = value;
        }
    }

    return evolution;
}

TemporalQueryExecutor::QueryResult TemporalQueryExecutor::getEdgesInTimeRange(uint32_t startSnapshot,
                                                                              uint32_t endSnapshot) {
    auto start = std::chrono::high_resolution_clock::now();

    QueryResult result;
    result.type = ResultType::EDGE_LIST;

    // Use set to avoid duplicates
    std::set<std::pair<std::string, std::string>> uniqueEdges;

    for (uint32_t snap = startSnapshot; snap <= endSnapshot; ++snap) {
        auto edges = store_->getEdgesAtSnapshot(snap);
        for (const auto& edge : edges) {
            uniqueEdges.insert({edge.sourceId, edge.destId});
        }
    }

    // Convert to result
    result.edges.assign(uniqueEdges.begin(), uniqueEdges.end());
    result.resultCount = result.edges.size();

    auto end = std::chrono::high_resolution_clock::now();
    result.executionTimeMs = std::chrono::duration<double, std::milli>(end - start).count();

    return result;
}

std::map<uint32_t, size_t> TemporalQueryExecutor::countEdgesOverTime(uint32_t startSnapshot, uint32_t endSnapshot) {
    std::map<uint32_t, size_t> counts;

    for (uint32_t snap = startSnapshot; snap <= endSnapshot; ++snap) {
        auto edges = store_->getEdgesAtSnapshot(snap);
        counts[snap] = edges.size();
    }

    return counts;
}

std::vector<std::pair<uint32_t, bool>> TemporalQueryExecutor::findEdgeTransitions(const std::string& sourceId,
                                                           const std::string& destId,
                                                           uint32_t maxSnapshots) {
    std::vector<std::pair<uint32_t, bool>> transitions;
    bool previousState = false;

    for (uint32_t snap = 0; snap < maxSnapshots; ++snap) {
        bool currentState = store_->edgeExistsAtSnapshot(sourceId, destId, snap);

        if (currentState != previousState) {
            transitions.push_back({snap, currentState});
            previousState = currentState;
        }
    }

    return transitions;
}

std::vector<std::string> TemporalQueryExecutor::getNeighborsAtSnapshot(const std::string& nodeId,
                                                uint32_t snapshotId,
                                                const std::string& direction) {
    std::set<std::string> neighbors;
    auto edges = store_->getEdgesAtSnapshot(snapshotId);

    for (const auto& edge : edges) {
        if (direction == "out" || direction == "both") {
            if (edge.sourceId == nodeId) {
                neighbors.insert(edge.destId);
            }
        }
        if (direction == "in" || direction == "both") {
            if (edge.destId == nodeId) {
                neighbors.insert(edge.sourceId);
            }
        }
    }

    return std::vector<std::string>(neighbors.begin(), neighbors.end());
}

std::map<uint32_t, size_t> TemporalQueryExecutor::computeTemporalDegree(const std::string& nodeId,
                                                 uint32_t startSnapshot,
                                                 uint32_t endSnapshot) {
    std::map<uint32_t, size_t> degrees;

    for (uint32_t snap = startSnapshot; snap <= endSnapshot; ++snap) {
        auto neighbors = getNeighborsAtSnapshot(nodeId, snap, "both");
        degrees[snap] = neighbors.size();
    }

    return degrees;
}

std::vector<uint32_t> TemporalQueryExecutor::findSnapshotsWithPropertyValue(const std::string& nodeId,
                                                     const std::string& propertyName,
                                                     const std::string& targetValue,
                                                     uint32_t maxSnapshots) {
    std::vector<uint32_t> matchingSnapshots;

    for (uint32_t snap = 0; snap < maxSnapshots; ++snap) {
        std::string value = store_->getNodePropertyAtSnapshot(nodeId, propertyName, snap);
        if (value == targetValue) {
            matchingSnapshots.push_back(snap);
        }
    }

    return matchingSnapshots;
}

void TemporalQueryExecutor::clearCache() {
    snapshotCache_.clear();
}

TemporalQueryExecutor::CacheStats TemporalQueryExecutor::getCacheStats() const {
    CacheStats stats;
    stats.size = snapshotCache_.size();
    stats.maxSize = maxCacheSize_;
    stats.hits = 0;  // Would need to track this
    stats.misses = 0;
    return stats;
}

TemporalQueryExecutor::QueryResult TemporalQueryExecutor::aggregateEdgeStats(uint32_t startSnapshot,
                                                                             uint32_t endSnapshot) {
    auto start = std::chrono::high_resolution_clock::now();

    QueryResult result;
    result.type = ResultType::AGGREGATE;

    size_t totalCount = 0;
    size_t minCount = SIZE_MAX;
    size_t maxCount = 0;
    size_t snapshotCount = 0;

    for (uint32_t snap = startSnapshot; snap <= endSnapshot; ++snap) {
        auto edges = store_->getEdgesAtSnapshot(snap);
        size_t count = edges.size();

        totalCount += count;
        minCount = std::min(minCount, count);
        maxCount = std::max(maxCount, count);
        snapshotCount++;
    }

    double avgCount = snapshotCount > 0 ?
        static_cast<double>(totalCount) / snapshotCount : 0.0;

    result.aggregates["total"] = totalCount;
    result.aggregates["average"] = avgCount;
    result.aggregates["min"] = minCount;
    result.aggregates["max"] = maxCount;
    result.aggregates["snapshots"] = snapshotCount;

    auto end = std::chrono::high_resolution_clock::now();
    result.executionTimeMs = std::chrono::duration<double, std::milli>(end - start).count();

    return result;
}
