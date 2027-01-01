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

#ifndef SNAPSHOT_MANAGER_H
#define SNAPSHOT_MANAGER_H

#include <chrono>
#include <cstdint>
#include <string>
#include <mutex>

/**
 * Decides when the open snapshot window closes and the next one opens.
 */
class SnapshotManager {
 public:
    enum class SnapshotMode {
        TIME_BASED,  // close after T seconds
        COUNT_BASED,  // close after K edges
        HYBRID  // close at whichever of T or K comes first
    };

 private:
    uint32_t currentSnapshotId_;
    uint32_t graphId_;
    uint32_t partitionId_;

    uint64_t currentEdgeCount_;  // edges recorded in the open snapshot
    std::chrono::time_point<std::chrono::system_clock> snapshotStartTime_;

    SnapshotMode mode_;
    uint64_t timeThresholdSeconds_;
    uint64_t edgeCountThreshold_;

    mutable std::mutex mutex_;

    bool isTimeThresholdReached() const;

    bool isEdgeCountThresholdReached() const;

 public:
    // timeThreshold is in seconds; edgeThreshold is edges per snapshot.
    SnapshotManager(uint32_t graphId,
                   uint32_t partitionId,
                   uint64_t timeThreshold = 60,
                   uint64_t edgeThreshold = 10000,
                   SnapshotMode mode = SnapshotMode::HYBRID);

    void recordEdge();

    bool shouldCreateSnapshot() const;

    // Returns the ID of the snapshot that was closed.
    uint32_t closeCurrentSnapshot();

    // Returns the ID of the new snapshot.
    uint32_t openNewSnapshot();

    uint32_t getCurrentSnapshotId() const;

    uint64_t getCurrentEdgeCount() const;

    uint32_t getGraphId() const;

    uint32_t getPartitionId() const;

    void updateThresholds(uint64_t timeThreshold, uint64_t edgeThreshold);

    void setMode(SnapshotMode mode);

    // Used on restart to continue numbering after the snapshots already on disk.
    void setCurrentSnapshotId(uint32_t snapshotId);

    // Accepts "time", "count" or "hybrid"; anything else maps to HYBRID.
    static SnapshotMode stringToMode(const std::string& modeStr);
};

#endif  // SNAPSHOT_MANAGER_H
