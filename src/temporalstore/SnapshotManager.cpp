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

#include "SnapshotManager.h"

SnapshotManager::SnapshotManager(uint32_t graphId,
                                 uint32_t partitionId,
                                 uint64_t timeThreshold,
                                 uint64_t edgeThreshold,
                                 SnapshotMode mode)
    : currentSnapshotId_(0),
      graphId_(graphId),
      partitionId_(partitionId),
      currentEdgeCount_(0),
      snapshotStartTime_(std::chrono::system_clock::now()),
      mode_(mode),
      timeThresholdSeconds_(timeThreshold),
      edgeCountThreshold_(edgeThreshold) {
}

bool SnapshotManager::isTimeThresholdReached() const {
    auto now = std::chrono::system_clock::now();
    auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(
        now - snapshotStartTime_).count();
    return elapsed >= timeThresholdSeconds_;
}

bool SnapshotManager::isEdgeCountThresholdReached() const {
    return currentEdgeCount_ >= edgeCountThreshold_;
}

void SnapshotManager::recordEdge() {
    std::lock_guard<std::mutex> lock(mutex_);
    currentEdgeCount_++;
}

bool SnapshotManager::shouldCreateSnapshot() const {
    std::lock_guard<std::mutex> lock(mutex_);

    switch (mode_) {
        case SnapshotMode::TIME_BASED:
            return isTimeThresholdReached();

        case SnapshotMode::COUNT_BASED:
            return isEdgeCountThresholdReached();

        case SnapshotMode::HYBRID:
            return isTimeThresholdReached() || isEdgeCountThresholdReached();

        default:
            return false;
    }
}

uint32_t SnapshotManager::closeCurrentSnapshot() {
    std::lock_guard<std::mutex> lock(mutex_);
    uint32_t closedSnapshotId = currentSnapshotId_;

    // Reset counters
    currentEdgeCount_ = 0;
    snapshotStartTime_ = std::chrono::system_clock::now();

    return closedSnapshotId;
}

uint32_t SnapshotManager::openNewSnapshot() {
    std::lock_guard<std::mutex> lock(mutex_);
    currentSnapshotId_++;
    currentEdgeCount_ = 0;
    snapshotStartTime_ = std::chrono::system_clock::now();
    return currentSnapshotId_;
}

uint32_t SnapshotManager::getCurrentSnapshotId() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return currentSnapshotId_;
}

uint64_t SnapshotManager::getCurrentEdgeCount() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return currentEdgeCount_;
}

uint32_t SnapshotManager::getGraphId() const {
    return graphId_;
}

uint32_t SnapshotManager::getPartitionId() const {
    return partitionId_;
}

void SnapshotManager::updateThresholds(uint64_t timeThreshold, uint64_t edgeThreshold) {
    std::lock_guard<std::mutex> lock(mutex_);
    timeThresholdSeconds_ = timeThreshold;
    edgeCountThreshold_ = edgeThreshold;
}

void SnapshotManager::setMode(SnapshotMode mode) {
    std::lock_guard<std::mutex> lock(mutex_);
    mode_ = mode;
}

void SnapshotManager::setCurrentSnapshotId(uint32_t snapshotId) {
    std::lock_guard<std::mutex> lock(mutex_);
    currentSnapshotId_ = snapshotId;
    currentEdgeCount_ = 0;
    snapshotStartTime_ = std::chrono::system_clock::now();
}

SnapshotManager::SnapshotMode SnapshotManager::stringToMode(const std::string& modeStr) {
    if (modeStr == "time") return SnapshotMode::TIME_BASED;
    if (modeStr == "count") return SnapshotMode::COUNT_BASED;
    if (modeStr == "hybrid") return SnapshotMode::HYBRID;
    return SnapshotMode::HYBRID;  // Default
}
