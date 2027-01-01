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

#ifndef EDGE_LIFESPAN_BITMAP_H
#define EDGE_LIFESPAN_BITMAP_H

#include <roaring/roaring.h>
#include <vector>
#include <cstdint>
#include <string>
#include <cstring>
#include <memory>

/**
 * Records which snapshots an edge appears in, as a Roaring bitmap:
 * bit N is set when the edge exists in snapshot N.
 */
class EdgeLifespanBitmap {
 private:
    roaring_bitmap_t* bitmap_;

 public:
    EdgeLifespanBitmap();

    // totalSnapshots is ignored; the bitmap grows as bits are set.
    explicit EdgeLifespanBitmap(uint32_t totalSnapshots);

    ~EdgeLifespanBitmap();

    EdgeLifespanBitmap(const EdgeLifespanBitmap& other);

    EdgeLifespanBitmap(EdgeLifespanBitmap&& other) noexcept;

    EdgeLifespanBitmap& operator=(const EdgeLifespanBitmap& other);

    EdgeLifespanBitmap& operator=(EdgeLifespanBitmap&& other) noexcept;

    void set(uint32_t snapshotId);

    bool contains(uint32_t snapshotId) const;

    void remove(uint32_t snapshotId);

    // Snapshot IDs with the bit set, in ascending order.
    std::vector<uint32_t> getActiveSnapshots() const;

    uint32_t countActiveSnapshots() const;

    // Same as countActiveSnapshots().
    uint64_t cardinality() const;

    EdgeLifespanBitmap intersect(const EdgeLifespanBitmap& other) const;

    EdgeLifespanBitmap unionWith(const EdgeLifespanBitmap& other) const;

    // Symmetric difference (XOR), not A minus B.
    EdgeLifespanBitmap difference(const EdgeLifespanBitmap& other) const;

    // True if any bit in [start, end] (inclusive) is set.
    bool intersectsRange(uint32_t start, uint32_t end) const;

    // Number of set bits in [start, end] (inclusive).
    uint64_t countInRange(uint32_t start, uint32_t end) const;

    // Roaring portable format, readable on any architecture.
    std::string serialize() const;

    static EdgeLifespanBitmap deserialize(const std::string& data);

    size_t getSizeBytes() const;

    // Call after bulk additions to pick the most compact container types.
    void optimize();

    void clear();

    bool isEmpty() const;

    roaring_bitmap_t* getBitmap() const;

    // Older API, kept for existing callers.
    void setBit(uint32_t snapshotId, bool value);

    bool getBit(uint32_t snapshotId) const;

    // Highest set snapshot ID + 1, or 0 if empty.
    uint32_t getTotalSnapshots() const;
};

#endif  // EDGE_LIFESPAN_BITMAP_H
