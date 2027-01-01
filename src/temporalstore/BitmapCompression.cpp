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

#include "BitmapCompression.h"

uint32_t BitmapCompression::packRun(uint32_t length, bool value) {
    return (length & RUN_LENGTH_MASK) | (value ? VALUE_BIT : 0);
}

void BitmapCompression::unpackRun(uint32_t packed, uint32_t& length, bool& value) {
    length = packed & RUN_LENGTH_MASK;
    value = (packed & VALUE_BIT) != 0;
}

std::vector<uint32_t> BitmapCompression::compress(const std::vector<uint64_t>& bitmap,
                                      uint32_t totalBits) {
    std::vector<uint32_t> compressed;

    if (bitmap.empty() || totalBits == 0) {
        return compressed;
    }

    // Track current run
    bool currentValue = false;
    uint32_t runLength = 0;

    // Get first bit to start
    size_t wordIdx = 0;
    uint8_t bitIdx = 0;
    currentValue = (bitmap[0] & 1) != 0;
    runLength = 1;

    // Iterate through all bits
    for (uint32_t i = 1; i < totalBits; ++i) {
        wordIdx = i / 64;
        bitIdx = i % 64;

        bool bit = (bitmap[wordIdx] & (1ULL << bitIdx)) != 0;

        if (bit == currentValue) {
            // Continue current run
            runLength++;

            // Check for overflow (max run length is 2^31-1)
            if (runLength == RUN_LENGTH_MASK) {
                compressed.push_back(packRun(runLength, currentValue));
                runLength = 0;
                currentValue = bit;
            }
        } else {
            // End current run, start new one
            compressed.push_back(packRun(runLength, currentValue));
            currentValue = bit;
            runLength = 1;
        }
    }

    // Add final run
    if (runLength > 0) {
        compressed.push_back(packRun(runLength, currentValue));
    }

    return compressed;
}

std::vector<uint64_t> BitmapCompression::decompress(const std::vector<uint32_t>& compressed,
                                       uint32_t totalBits) {
    size_t numWords = (totalBits + 63) / 64;
    std::vector<uint64_t> bitmap(numWords, 0);

    if (compressed.empty() || totalBits == 0) {
        return bitmap;
    }

    uint32_t currentBit = 0;

    for (uint32_t packed : compressed) {
        uint32_t runLength;
        bool value;
        unpackRun(packed, runLength, value);

        // Set bits for this run
        for (uint32_t i = 0; i < runLength && currentBit < totalBits; ++i, ++currentBit) {
            if (value) {
                size_t wordIdx = currentBit / 64;
                uint8_t bitIdx = currentBit % 64;
                bitmap[wordIdx] |= (1ULL << bitIdx);
            }
        }
    }

    return bitmap;
}

double BitmapCompression::compressionRatio(size_t originalSize, size_t compressedSize) {
    if (compressedSize == 0) return 0.0;
    return static_cast<double>(originalSize) / static_cast<double>(compressedSize);
}

size_t BitmapCompression::estimateCompressedSize(const std::vector<uint64_t>& bitmap,
                                     uint32_t totalBits) {
    if (bitmap.empty() || totalBits == 0) {
        return 0;
    }

    uint32_t runCount = 0;
    bool currentValue = (bitmap[0] & 1) != 0;

    for (uint32_t i = 1; i < totalBits; ++i) {
        size_t wordIdx = i / 64;
        uint8_t bitIdx = i % 64;
        bool bit = (bitmap[wordIdx] & (1ULL << bitIdx)) != 0;

        if (bit != currentValue) {
            runCount++;
            currentValue = bit;
        }
    }
    runCount++;  // Final run

    return runCount * sizeof(uint32_t);
}

bool BitmapCompression::shouldCompress(const std::vector<uint64_t>& bitmap,
                          uint32_t totalBits) {
    size_t originalSize = bitmap.size() * sizeof(uint64_t);
    size_t estimatedSize = estimateCompressedSize(bitmap, totalBits);

    // Only compress if we save at least 25%
    return estimatedSize < (originalSize * 3 / 4);
}
