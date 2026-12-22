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

#ifndef BITMAP_COMPRESSION_H
#define BITMAP_COMPRESSION_H

#include <vector>
#include <cstdint>
#include <algorithm>

/**
 * Run-length encoding for plain uint64_t-word bitmaps. Not used by the
 * current on-disk formats, which store Roaring bitmaps.
 *
 * Each uint32_t holds one run: bits 0-30 are the run length, bit 31 the
 * bit value. Example: 1110000111111 -> [(3,1), (4,0), (6,1)].
 */
class BitmapCompression {
 private:
    static const uint32_t RUN_LENGTH_MASK = 0x7FFFFFFF;
    static const uint32_t VALUE_BIT = 0x80000000;

    static inline uint32_t packRun(uint32_t length, bool value);

    static inline void unpackRun(uint32_t packed, uint32_t& length, bool& value);

 public:
    // totalBits is the number of significant bits in bitmap.
    static std::vector<uint32_t> compress(const std::vector<uint64_t>& bitmap,
                                          uint32_t totalBits);

    static std::vector<uint64_t> decompress(const std::vector<uint32_t>& compressed,
                                           uint32_t totalBits);

    // originalSize / compressedSize, so 10.5 means 10.5:1.
    static double compressionRatio(size_t originalSize, size_t compressedSize);

    // Compressed size in bytes, without building the output.
    static size_t estimateCompressedSize(const std::vector<uint64_t>& bitmap,
                                         uint32_t totalBits);

    // True if the estimate is under 75% of the raw size.
    static bool shouldCompress(const std::vector<uint64_t>& bitmap,
                              uint32_t totalBits);
};

#endif  // BITMAP_COMPRESSION_H

