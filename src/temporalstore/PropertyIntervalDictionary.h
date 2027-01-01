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

#ifndef PROPERTY_INTERVAL_DICTIONARY_H
#define PROPERTY_INTERVAL_DICTIONARY_H

#include <map>
#include <vector>
#include <string>
#include <algorithm>
#include <cstdint>
#include <limits>

// A property value and the snapshot range [startSnapshot, endSnapshot] it held for.
struct PropertyInterval {
    std::string value;
    uint32_t startSnapshot;
    uint32_t endSnapshot;  // UINT32_MAX means still current

    PropertyInterval(const std::string& val, uint32_t start, uint32_t end = UINT32_MAX)
        : value(val), startSnapshot(start), endSnapshot(end) {}

    bool contains(uint32_t snapshotId) const {
        return snapshotId >= startSnapshot && snapshotId <= endSnapshot;
    }
};

/**
 * Value history for each property key of one node or edge.
 *
 *   dict.addOrUpdateProperty("color", "red", 1);
 *   dict.addOrUpdateProperty("color", "blue", 5);
 *   dict.getValueAtSnapshot("color", 3);  // "red"
 *   dict.getValueAtSnapshot("color", 7);  // "blue"
 */
class PropertyIntervalDictionary {
 private:
    // Intervals per key, sorted by startSnapshot.
    std::map<std::string, std::vector<PropertyInterval>> properties_;

 public:
    PropertyIntervalDictionary() = default;

    // Sets key = value from snapshotId onwards and closes the previous
    // interval at snapshotId - 1.
    void addOrUpdateProperty(const std::string& key,
                            const std::string& value,
                            uint32_t snapshotId);

    // Binary search over the key's intervals. Returns "" if the key has no
    // value at that snapshot.
    std::string getValueAtSnapshot(const std::string& key,
                                   uint32_t snapshotId) const;

    std::vector<PropertyInterval> getIntervals(const std::string& key) const;

    std::vector<std::string> getPropertyKeys() const;

    bool hasProperty(const std::string& key) const;

    size_t getTotalIntervals() const;

    // Format: {"color":[{"v":"red","s":1,"e":10},{"v":"blue","s":11,"e":4294967295}]}
    std::string serialize() const;

    // Rough estimate: key sizes plus interval data.
    size_t estimateMemoryBytes() const;
};

#endif  // PROPERTY_INTERVAL_DICTIONARY_H

