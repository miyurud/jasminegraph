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

#include "EdgeLifespanBitmap.h"

EdgeLifespanBitmap::EdgeLifespanBitmap() {
    bitmap_ = roaring_bitmap_create();
}

EdgeLifespanBitmap::EdgeLifespanBitmap(uint32_t totalSnapshots) {
    bitmap_ = roaring_bitmap_create();
}

EdgeLifespanBitmap::~EdgeLifespanBitmap() {
    if (bitmap_) {
        roaring_bitmap_free(bitmap_);
    }
}

EdgeLifespanBitmap::EdgeLifespanBitmap(const EdgeLifespanBitmap& other) {
    bitmap_ = roaring_bitmap_copy(other.bitmap_);
}

EdgeLifespanBitmap::EdgeLifespanBitmap(EdgeLifespanBitmap&& other) noexcept {
    bitmap_ = other.bitmap_;
    other.bitmap_ = nullptr;
}

EdgeLifespanBitmap& EdgeLifespanBitmap::operator=(const EdgeLifespanBitmap& other) {
    if (this != &other) {
        if (bitmap_) roaring_bitmap_free(bitmap_);
        bitmap_ = roaring_bitmap_copy(other.bitmap_);
    }
    return *this;
}

EdgeLifespanBitmap& EdgeLifespanBitmap::operator=(EdgeLifespanBitmap&& other) noexcept {
    if (this != &other) {
        if (bitmap_) roaring_bitmap_free(bitmap_);
        bitmap_ = other.bitmap_;
        other.bitmap_ = nullptr;
    }
    return *this;
}

void EdgeLifespanBitmap::set(uint32_t snapshotId) {
    roaring_bitmap_add(bitmap_, snapshotId);
}

bool EdgeLifespanBitmap::contains(uint32_t snapshotId) const {
    return roaring_bitmap_contains(bitmap_, snapshotId);
}

void EdgeLifespanBitmap::remove(uint32_t snapshotId) {
    roaring_bitmap_remove(bitmap_, snapshotId);
}

std::vector<uint32_t> EdgeLifespanBitmap::getActiveSnapshots() const {
    uint64_t card = roaring_bitmap_get_cardinality(bitmap_);
    std::vector<uint32_t> result(card);
    roaring_bitmap_to_uint32_array(bitmap_, result.data());
    return result;
}

uint32_t EdgeLifespanBitmap::countActiveSnapshots() const {
    return static_cast<uint32_t>(roaring_bitmap_get_cardinality(bitmap_));
}

uint64_t EdgeLifespanBitmap::cardinality() const {
    return roaring_bitmap_get_cardinality(bitmap_);
}

EdgeLifespanBitmap EdgeLifespanBitmap::intersect(const EdgeLifespanBitmap& other) const {
    EdgeLifespanBitmap result;
    roaring_bitmap_free(result.bitmap_);
    result.bitmap_ = roaring_bitmap_and(bitmap_, other.bitmap_);
    return result;
}

EdgeLifespanBitmap EdgeLifespanBitmap::unionWith(const EdgeLifespanBitmap& other) const {
    EdgeLifespanBitmap result;
    roaring_bitmap_free(result.bitmap_);
    result.bitmap_ = roaring_bitmap_or(bitmap_, other.bitmap_);
    return result;
}

EdgeLifespanBitmap EdgeLifespanBitmap::difference(const EdgeLifespanBitmap& other) const {
    EdgeLifespanBitmap result;
    roaring_bitmap_free(result.bitmap_);
    result.bitmap_ = roaring_bitmap_xor(bitmap_, other.bitmap_);
    return result;
}

bool EdgeLifespanBitmap::intersectsRange(uint32_t start, uint32_t end) const {
    return roaring_bitmap_range_cardinality(bitmap_, start, end + 1) > 0;
}

uint64_t EdgeLifespanBitmap::countInRange(uint32_t start, uint32_t end) const {
    return roaring_bitmap_range_cardinality(bitmap_, start, end + 1);
}

std::string EdgeLifespanBitmap::serialize() const {
    size_t size = roaring_bitmap_portable_size_in_bytes(bitmap_);
    std::string buffer(size, '\0');
    roaring_bitmap_portable_serialize(bitmap_, buffer.data());
    return buffer;
}

EdgeLifespanBitmap EdgeLifespanBitmap::deserialize(const std::string& data) {
    EdgeLifespanBitmap bitmap;
    roaring_bitmap_free(bitmap.bitmap_);
    bitmap.bitmap_ = roaring_bitmap_portable_deserialize(data.data());
    return bitmap;
}

size_t EdgeLifespanBitmap::getSizeBytes() const {
    return roaring_bitmap_portable_size_in_bytes(bitmap_);
}

void EdgeLifespanBitmap::optimize() {
    roaring_bitmap_run_optimize(bitmap_);
}

void EdgeLifespanBitmap::clear() {
    roaring_bitmap_clear(bitmap_);
}

bool EdgeLifespanBitmap::isEmpty() const {
    return roaring_bitmap_is_empty(bitmap_);
}

roaring_bitmap_t* EdgeLifespanBitmap::getBitmap() const {
    return bitmap_;
}

void EdgeLifespanBitmap::setBit(uint32_t snapshotId, bool value) {
    if (value) {
        set(snapshotId);
    } else {
        remove(snapshotId);
    }
}

bool EdgeLifespanBitmap::getBit(uint32_t snapshotId) const {
    return contains(snapshotId);
}

uint32_t EdgeLifespanBitmap::getTotalSnapshots() const {
    if (isEmpty()) return 0;
    return roaring_bitmap_maximum(bitmap_) + 1;
}
