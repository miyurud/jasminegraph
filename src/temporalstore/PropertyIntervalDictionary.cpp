/**
Copyright 2026 JasmineGraph Team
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

#include "PropertyIntervalDictionary.h"

void PropertyIntervalDictionary::addOrUpdateProperty(const std::string& key,
                        const std::string& value,
                        uint32_t snapshotId) {
    auto& intervals = properties_[key];

    // Case 1: First value for this property
    if (intervals.empty()) {
        intervals.emplace_back(value, snapshotId);
        return;
    }

    // Case 2: Close the most recent interval and add new one
    PropertyInterval& lastInterval = intervals.back();
    if (lastInterval.endSnapshot == UINT32_MAX) {
        // Close the previous interval at snapshot before current
        lastInterval.endSnapshot = snapshotId - 1;
    }

    // Add new interval (open-ended)
    intervals.emplace_back(value, snapshotId);
}

std::string PropertyIntervalDictionary::getValueAtSnapshot(const std::string& key,
                               uint32_t snapshotId) const {
    auto it = properties_.find(key);
    if (it == properties_.end()) {
        return "";  // Property doesn't exist
    }

    const auto& intervals = it->second;

    // Binary search for the interval containing snapshotId
    auto intervalIt = std::lower_bound(
        intervals.begin(),
        intervals.end(),
        snapshotId,
        [](const PropertyInterval& interval, uint32_t snapId) {
            return interval.endSnapshot < snapId;
        });

    if (intervalIt != intervals.end() && intervalIt->contains(snapshotId)) {
        return intervalIt->value;
    }

    return "";  // Property didn't exist at this snapshot
}

std::vector<PropertyInterval> PropertyIntervalDictionary::getIntervals(const std::string& key) const {
    auto it = properties_.find(key);
    if (it != properties_.end()) {
        return it->second;
    }
    return {};
}

std::vector<std::string> PropertyIntervalDictionary::getPropertyKeys() const {
    std::vector<std::string> keys;
    for (const auto& pair : properties_) {
        keys.push_back(pair.first);
    }
    return keys;
}

bool PropertyIntervalDictionary::hasProperty(const std::string& key) const {
    return properties_.find(key) != properties_.end();
}

size_t PropertyIntervalDictionary::getTotalIntervals() const {
    size_t count = 0;
    for (const auto& pair : properties_) {
        count += pair.second.size();
    }
    return count;
}

std::string PropertyIntervalDictionary::serialize() const {
    std::string result = "{";
    bool first = true;

    for (const auto& pair : properties_) {
        if (!first) result += ",";
        first = false;

        const std::string& key = pair.first;
        const std::vector<PropertyInterval>& intervals = pair.second;

        result += "\"" + key + "\":[";
        for (size_t i = 0; i < intervals.size(); ++i) {
            if (i > 0) result += ",";
            const auto& interval = intervals[i];
            result += "{\"v\":\"" + interval.value +
                     "\",\"s\":" + std::to_string(interval.startSnapshot) +
                     ",\"e\":" + std::to_string(interval.endSnapshot) + "}";
        }
        result += "]";
    }

    result += "}";
    return result;
}

size_t PropertyIntervalDictionary::estimateMemoryBytes() const {
    size_t total = 0;
    for (const auto& pair : properties_) {
        total += pair.first.size();
        for (const auto& interval : pair.second) {
            total += interval.value.size() + sizeof(uint32_t) * 2;
        }
    }
    return total;
}
