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

#ifndef TEMPORAL_STORE_PERSISTENCE_H
#define TEMPORAL_STORE_PERSISTENCE_H

#include <string>
#include <fstream>
#include <vector>
#include <map>
#include <cstring>
#include <chrono>
#include <cerrno>
#include <cstdlib>
#include <cstdio>
#include <limits>
#include <unordered_map>
#include <unordered_set>
#include <algorithm>
#include <cctype>
#include <dirent.h>
#include <functional>
#include "EdgeLifespanBitmap.h"
#include "PropertyIntervalDictionary.h"
#include "BitmapCompression.h"

/**
 * Reads and writes temporal store files for one graph partition, all in the
 * same directory:
 *
 *   graph{G}_part{P}_snap{S}.delta  edge bitmaps of one closed snapshot window
 *                                   (written on every snapshot close)
 *   graph{G}_part{P}_nodes.dict     node ID dictionary shared by the delta files
 *   graph{G}_part{P}_snapmeta.bin   one record per closed snapshot
 *   graph{G}_part{P}_bitmaps.ebm    legacy cumulative index; read if present,
 *                                   no longer written
 */
class TemporalStorePersistence {
 private:
    // BitmapFileHeader::flags values for .delta files.
    static const uint32_t FLAG_DELTA_DICT_ENCODED = 0x00000002;
    static const uint32_t FLAG_DELTA_SINGLE_SNAPSHOT = 0x00000004;
    static const uint32_t FLAG_DELTA_PERSISTENT_DICT = 0x00000008;

    enum class DictionaryLoadStatus {
        OK,
        NOT_FOUND,
        INVALID
    };

    // 64-byte header of .ebm (magic "JGBINDEX") and .delta (magic "JGBDELTA") files.
    struct BitmapFileHeader {
        char     magic[8];
        uint32_t version;  // 1
        uint32_t graphId;
        uint32_t partitionId;
        uint32_t latestSnapshotId;  // highest snapshot ID stored in bitmaps
        uint64_t edgeCount;  // number of edge records
        uint64_t timestamp;  // write time (ns since epoch)
        uint32_t flags;
        char     reserved[20];
    };  // 64 bytes

    // 32-byte header of _snapmeta.bin, followed by one SnapshotMetaRecord per snapshot.
    struct MetaFileHeader {
        char     magic[8];  // "JGMETA00"
        uint32_t version;  // 1
        uint32_t graphId;
        uint32_t partitionId;
        char     reserved[12];
    };  // 32 bytes

    // Strings are stored as a uint32_t length followed by the bytes.
    static void writeString(std::ofstream& file, const std::string& str);

    static std::string readString(std::ifstream& file);

    static bool parseGraphAndPartitionFromBitmapIndexPath(const std::string& filePath,
                                                          uint32_t& graphId,
                                                          uint32_t& partitionId,
                                                          std::string& baseDir);

    static bool tryParseSnapshotIdFromDeltaFilename(const std::string& filename,
                                                    uint32_t graphId,
                                                    uint32_t partitionId,
                                                    uint32_t& snapshotId);

    struct NodeDictionaryFileHeader {
        char magic[8];  // "JGNDICT0"
        uint32_t version;
        uint32_t graphId;
        uint32_t partitionId;
        uint64_t nodeCount;
        char reserved[8];
    };

    static DictionaryLoadStatus loadNodeDictionary(
        const std::string& dictionaryPath,
        uint32_t expectedGraphId,
        uint32_t expectedPartitionId,
        std::vector<std::string>& indexToNode,
        std::unordered_map<std::string, uint32_t>* nodeToIndex = nullptr);

    // Writes to dictionaryPath + ".tmp", then renames it over dictionaryPath.
    static bool saveNodeDictionaryAtomic(
        const std::string& dictionaryPath,
        uint32_t graphId,
        uint32_t partitionId,
        const std::vector<std::string>& indexToNode);

 public:
    struct SnapshotMetaRecord {
        uint32_t snapshotId;
        uint32_t _pad;
        uint64_t totalEdges;  // total edges after this snapshot
        uint64_t newEdges;  // edges first seen in this snapshot
        uint64_t timestamp;  // close time (ns since epoch)
    };  // 32 bytes

    // graph{G}_part{P}_bitmaps.ebm (legacy).
    static std::string generateBitmapFilePath(const std::string& baseDir,
                                              uint32_t graphId,
                                              uint32_t partitionId);

    // graph{G}_part{P}_snap{S}.delta
    static std::string generateBitmapDeltaFilePath(const std::string& baseDir,
                                                   uint32_t graphId,
                                                   uint32_t partitionId,
                                                   uint32_t snapshotId);

    // graph{G}_part{P}_snapmeta.bin
    static std::string generateMetaFilePath(const std::string& baseDir,
                                            uint32_t graphId,
                                            uint32_t partitionId);

    // graph{G}_part{P}_nodes.dict
    static std::string generateNodeDictionaryFilePath(const std::string& baseDir,
                                                      uint32_t graphId,
                                                      uint32_t partitionId);

    // Writes a full legacy .ebm index. Only used by mergeBitmapIndexWithWindow().
    template<typename EdgeBitmapMap>
    static bool saveBitmapIndex(
        const std::string& filePath,
        uint32_t graphId,
        uint32_t partitionId,
        uint32_t latestSnapshotId,
        const EdgeBitmapMap& edgeBitmaps);

    /**
     * Merges a window into an existing legacy .ebm index in one streaming
     * pass, without loading the whole file. Bitmaps of keys in both are
     * OR-ed; other keys are kept or appended. Has no callers at present.
     */
    template<typename EdgeBitmapMap>
    static bool mergeBitmapIndexWithWindow(
        const std::string& filePath,
        uint32_t graphId,
        uint32_t partitionId,
        uint32_t latestSnapshotId,
        const EdgeBitmapMap& windowBitmaps,
        uint64_t* mergedEdgeCount = nullptr);

    // Writes one snapshot window to its own .delta file and updates the node dictionary.
    template<typename EdgeBitmapMap>
    static bool appendBitmapDeltaWindow(const std::string& baseDir,
                                        uint32_t graphId,
                                        uint32_t partitionId,
                                        uint32_t snapshotId,
                                        const EdgeBitmapMap& windowBitmaps,
                                        uint64_t* savedEdgeCount = nullptr);

    /**
     * Calls handler for every edge with a bit set in [0, snapshotId]. Reads
     * the .ebm file at filePath if it exists; otherwise reads every .delta
     * file of the same graph and partition with S <= snapshotId. An edge
     * stored in several delta files is reported once per file.
     * The handler returns false to stop early.
     */
    using EdgeHandler = std::function<bool(const std::string& sourceId, const std::string& destId)>;
    static bool forEachActiveBitmapEdgeAtSnapshot(const std::string& filePath,
                                                  uint32_t snapshotId,
                                                  const EdgeHandler& handler);

    // Loads a legacy .ebm index into edgeBitmaps and returns the IDs from its header.
    template<typename EdgeBitmapMap>
    static bool loadBitmapIndex(
        const std::string& filePath,
        uint32_t& graphId,
        uint32_t& partitionId,
        uint32_t& latestSnapshotId,
        EdgeBitmapMap& edgeBitmaps);

    // Appends one record, creating the file and its header on first use.
    static bool appendSnapshotMeta(
        const std::string& metaFilePath,
        uint32_t graphId,
        uint32_t partitionId,
        uint32_t snapshotId,
        uint64_t totalEdges,
        uint64_t newEdges);

    // All records, oldest first. Empty if the file does not exist.
    static std::vector<SnapshotMetaRecord> readAllSnapmeta(const std::string& metaFilePath);

    // UINT32_MAX if the file does not exist or has no records.
    static uint32_t readLatestSnapshotId(const std::string& metaFilePath);
};

#endif  // TEMPORAL_STORE_PERSISTENCE_H
