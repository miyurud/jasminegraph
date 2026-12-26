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

#include "TemporalStorePersistence.h"

#include "TemporalStore.h"

void TemporalStorePersistence::writeString(std::ofstream& file, const std::string& str) {
    uint32_t length = str.length();
    file.write(reinterpret_cast<const char*>(&length), sizeof(uint32_t));
    file.write(str.data(), length);
}

std::string TemporalStorePersistence::readString(std::ifstream& file) {
    uint32_t length;
    file.read(reinterpret_cast<char*>(&length), sizeof(uint32_t));

    std::string str(length, '\0');
    file.read(&str[0], length);
    return str;
}

bool TemporalStorePersistence::parseGraphAndPartitionFromBitmapIndexPath(const std::string& filePath,
                                                      uint32_t& graphId,
                                                      uint32_t& partitionId,
                                                      std::string& baseDir) {
    const std::string marker = "/graph";
    size_t markerPos = filePath.rfind(marker);
    if (markerPos == std::string::npos) {
        return false;
    }

    baseDir = filePath.substr(0, markerPos);
    std::string tail = filePath.substr(markerPos + 1);

    const std::string prefix = "graph";
    const std::string mid = "_part";
    const std::string suffix = "_bitmaps.ebm";
    if (tail.rfind(prefix, 0) != 0 ||
        tail.size() <= prefix.size() + mid.size() + suffix.size() ||
        tail.compare(tail.size() - suffix.size(), suffix.size(), suffix) != 0) {
        return false;
    }

    size_t partPos = tail.find(mid, prefix.size());
    if (partPos == std::string::npos) {
        return false;
    }

    std::string graphText = tail.substr(prefix.size(), partPos - prefix.size());
    std::string partitionText =
        tail.substr(partPos + mid.size(), tail.size() - (partPos + mid.size()) - suffix.size());
    if (graphText.empty() || partitionText.empty()) {
        return false;
    }
    const auto isDigits = [](const std::string& value) {
        return std::all_of(value.begin(), value.end(), [](unsigned char ch) { return std::isdigit(ch); });
    };
    if (!isDigits(graphText) || !isDigits(partitionText)) {
        return false;
    }

    graphId = static_cast<uint32_t>(std::stoul(graphText));
    partitionId = static_cast<uint32_t>(std::stoul(partitionText));
    return true;
}

bool TemporalStorePersistence::tryParseSnapshotIdFromDeltaFilename(const std::string& filename,
                                                uint32_t graphId,
                                                uint32_t partitionId,
                                                uint32_t& snapshotId) {
    std::string prefix = "graph" + std::to_string(graphId) +
                         "_part" + std::to_string(partitionId) +
                         "_snap";
    const std::string suffix = ".delta";

    if (filename.rfind(prefix, 0) != 0) {
        return false;
    }

    size_t dotPos = filename.rfind(suffix);
    if (dotPos == std::string::npos || dotPos <= prefix.length()) {
        return false;
    }
    if (dotPos + suffix.length() != filename.length()) {
        return false;
    }

    std::string snapIdStr = filename.substr(prefix.length(), dotPos - prefix.length());
    if (snapIdStr.empty()) {
        return false;
    }

    errno = 0;
    char* endPtr = nullptr;
    unsigned long parsed = std::strtoul(snapIdStr.c_str(), &endPtr, 10);
    if (errno != 0 || endPtr == snapIdStr.c_str() || *endPtr != '\0' ||
        parsed > static_cast<unsigned long>(std::numeric_limits<uint32_t>::max())) {
        return false;
    }

    snapshotId = static_cast<uint32_t>(parsed);
    return true;
}

TemporalStorePersistence::DictionaryLoadStatus TemporalStorePersistence::loadNodeDictionary(
    const std::string& dictionaryPath,
    uint32_t expectedGraphId,
    uint32_t expectedPartitionId,
    std::vector<std::string>& indexToNode,
    std::unordered_map<std::string, uint32_t>* nodeToIndex) {
    indexToNode.clear();
    if (nodeToIndex != nullptr) {
        nodeToIndex->clear();
    }

    std::ifstream file(dictionaryPath, std::ios::binary);
    if (!file.is_open()) {
        return DictionaryLoadStatus::NOT_FOUND;
    }

    NodeDictionaryFileHeader header;
    file.read(reinterpret_cast<char*>(&header), sizeof(NodeDictionaryFileHeader));
    if (!file.good()) {
        return DictionaryLoadStatus::INVALID;
    }

    if (std::memcmp(header.magic, "JGNDICT0", 8) != 0 ||
        header.version != 1 ||
        header.graphId != expectedGraphId ||
        header.partitionId != expectedPartitionId) {
        return DictionaryLoadStatus::INVALID;
    }

    indexToNode.reserve(static_cast<size_t>(header.nodeCount));
    if (nodeToIndex != nullptr) {
        nodeToIndex->reserve(static_cast<size_t>(header.nodeCount) + 1);
    }

    for (uint64_t i = 0; i < header.nodeCount; ++i) {
        std::string nodeId = readString(file);
        if (!file.good()) {
            return DictionaryLoadStatus::INVALID;
        }

        if (nodeToIndex != nullptr) {
            auto inserted = nodeToIndex->emplace(nodeId, static_cast<uint32_t>(indexToNode.size()));
            if (!inserted.second) {
                return DictionaryLoadStatus::INVALID;
            }
        }
        indexToNode.push_back(std::move(nodeId));
    }

    return DictionaryLoadStatus::OK;
}

bool TemporalStorePersistence::saveNodeDictionaryAtomic(
    const std::string& dictionaryPath,
    uint32_t graphId,
    uint32_t partitionId,
    const std::vector<std::string>& indexToNode) {
    std::string tempPath = dictionaryPath + ".tmp";
    std::ofstream file(tempPath, std::ios::binary | std::ios::trunc);
    if (!file.is_open()) {
        return false;
    }

    NodeDictionaryFileHeader header;
    std::memcpy(header.magic, "JGNDICT0", 8);
    header.version = 1;
    header.graphId = graphId;
    header.partitionId = partitionId;
    header.nodeCount = indexToNode.size();
    std::memset(header.reserved, 0, sizeof(header.reserved));

    file.write(reinterpret_cast<const char*>(&header), sizeof(NodeDictionaryFileHeader));
    for (const auto& nodeId : indexToNode) {
        writeString(file, nodeId);
    }

    if (!file.good()) {
        file.close();
        std::remove(tempPath.c_str());
        return false;
    }

    file.close();
    if (std::rename(tempPath.c_str(), dictionaryPath.c_str()) != 0) {
        std::remove(tempPath.c_str());
        return false;
    }
    return true;
}

std::string TemporalStorePersistence::generateBitmapFilePath(const std::string& baseDir,
                                          uint32_t graphId,
                                          uint32_t partitionId) {
    return baseDir + "/graph" + std::to_string(graphId) +
           "_part" + std::to_string(partitionId) + "_bitmaps.ebm";
}

std::string TemporalStorePersistence::generateBitmapDeltaFilePath(const std::string& baseDir,
                                                              uint32_t graphId,
                                                              uint32_t partitionId,
                                                              uint32_t snapshotId) {
    return baseDir + "/graph" + std::to_string(graphId) +
        "_part" + std::to_string(partitionId) +
        "_snap" + std::to_string(snapshotId) + ".delta";
}

std::string TemporalStorePersistence::generateNodeDictionaryFilePath(const std::string& baseDir,
                                                                 uint32_t graphId,
                                                                 uint32_t partitionId) {
    return baseDir + "/graph" + std::to_string(graphId) +
        "_part" + std::to_string(partitionId) + "_nodes.dict";
}

std::string TemporalStorePersistence::generateMetaFilePath(const std::string& baseDir,
                                        uint32_t graphId,
                                        uint32_t partitionId) {
    return baseDir + "/graph" + std::to_string(graphId) +
           "_part" + std::to_string(partitionId) + "_snapmeta.bin";
}

bool TemporalStorePersistence::appendSnapshotMeta(
    const std::string& metaFilePath,
    uint32_t graphId,
    uint32_t partitionId,
    uint32_t snapshotId,
    uint64_t totalEdges,
    uint64_t newEdges) {
    // Create header on first write
    bool needsHeader = false;
    {
        std::ifstream check(metaFilePath, std::ios::binary);
        needsHeader = !check.is_open();
    }

    std::ofstream file(metaFilePath, std::ios::binary | std::ios::app);
    if (!file.is_open()) return false;

    if (needsHeader) {
        char hdr[32] = {};
        std::memcpy(hdr, "JGMETA00", 8);
        uint32_t ver = 1;
        std::memcpy(hdr + 8,  &ver,         4);
        std::memcpy(hdr + 12, &graphId,      4);
        std::memcpy(hdr + 16, &partitionId,  4);
        file.write(hdr, 32);
    }

    SnapshotMetaRecord rec;
    rec.snapshotId = snapshotId;
    rec._pad       = 0;
    rec.totalEdges = totalEdges;
    rec.newEdges   = newEdges;
    rec.timestamp  = static_cast<uint64_t>(
        std::chrono::system_clock::now().time_since_epoch().count());

    file.write(reinterpret_cast<const char*>(&rec), sizeof(SnapshotMetaRecord));
    file.close();
    return true;
}

std::vector<TemporalStorePersistence::SnapshotMetaRecord> TemporalStorePersistence::readAllSnapmeta(
    const std::string& metaFilePath) {
    std::vector<SnapshotMetaRecord> records;
    std::ifstream file(metaFilePath, std::ios::binary | std::ios::ate);
    if (!file.is_open()) return records;

    std::streamsize fileSize = file.tellg();
    const std::streamsize HEADER_SIZE = static_cast<std::streamsize>(sizeof(MetaFileHeader));
    const std::streamsize RECORD_SIZE = static_cast<std::streamsize>(sizeof(SnapshotMetaRecord));

    if (fileSize < HEADER_SIZE) return records;

    std::streamsize dataSize = fileSize - HEADER_SIZE;
    std::streamsize nRecords = dataSize / RECORD_SIZE;
    if (nRecords <= 0) return records;

    file.seekg(HEADER_SIZE);
    records.resize(nRecords);
    file.read(reinterpret_cast<char*>(records.data()),
              nRecords * RECORD_SIZE);
    file.close();
    return records;
}

uint32_t TemporalStorePersistence::readLatestSnapshotId(const std::string& metaFilePath) {
    std::ifstream file(metaFilePath, std::ios::binary | std::ios::ate);
    if (!file.is_open()) return UINT32_MAX;

    std::streamsize fileSize = file.tellg();
    const std::streamsize HEADER_SIZE = static_cast<std::streamsize>(sizeof(MetaFileHeader));
    const std::streamsize RECORD_SIZE = static_cast<std::streamsize>(sizeof(SnapshotMetaRecord));

    if (fileSize < HEADER_SIZE + RECORD_SIZE) return UINT32_MAX;

    file.seekg(fileSize - RECORD_SIZE);
    SnapshotMetaRecord rec;
    file.read(reinterpret_cast<char*>(&rec), RECORD_SIZE);
    file.close();
    return rec.snapshotId;
}

template<typename EdgeBitmapMap>
bool TemporalStorePersistence::saveBitmapIndex(
    const std::string& filePath,
    uint32_t graphId,
    uint32_t partitionId,
    uint32_t latestSnapshotId,
    const EdgeBitmapMap& edgeBitmaps) {
    std::ofstream file(filePath, std::ios::binary | std::ios::trunc);
    if (!file.is_open()) return false;

    // Use a larger buffered stream to reduce syscall overhead for large bitmap dumps.
    std::vector<char> writeBuffer(4 * 1024 * 1024);
    file.rdbuf()->pubsetbuf(writeBuffer.data(), static_cast<std::streamsize>(writeBuffer.size()));

    // Write header
    BitmapFileHeader header;
    std::memcpy(header.magic, "JGBINDEX", 8);
    header.version          = 1;
    header.graphId          = graphId;
    header.partitionId      = partitionId;
    header.latestSnapshotId = latestSnapshotId;
    header.edgeCount        = edgeBitmaps.size();
    header.timestamp        = static_cast<uint64_t>(
        std::chrono::system_clock::now().time_since_epoch().count());
    header.flags            = 0;  // Roaring is self-compressed; no extra layer
    std::memset(header.reserved, 0, 20);
    file.write(reinterpret_cast<const char*>(&header), sizeof(BitmapFileHeader));

    // Write edge count
    uint64_t edgeCount = edgeBitmaps.size();
    file.write(reinterpret_cast<const char*>(&edgeCount), sizeof(uint64_t));

    // Write each edge: src, dst, serialized Roaring bitmap
    for (const auto& pair : edgeBitmaps) {
        const auto& key    = pair.first;
        const auto& bitmap = pair.second;

        writeString(file, key.sourceId);
        writeString(file, key.destId);

        std::string bitmapData = bitmap.serialize();
        uint32_t dataSize = static_cast<uint32_t>(bitmapData.size());
        file.write(reinterpret_cast<const char*>(&dataSize), sizeof(uint32_t));
        file.write(bitmapData.data(), dataSize);
    }

    file.close();
    return file.good();
}

template<typename EdgeBitmapMap>
bool TemporalStorePersistence::mergeBitmapIndexWithWindow(
    const std::string& filePath,
    uint32_t graphId,
    uint32_t partitionId,
    uint32_t latestSnapshotId,
    const EdgeBitmapMap& windowBitmaps,
    uint64_t* mergedEdgeCount) {
    using EdgeKey = typename EdgeBitmapMap::key_type;

    // Fast-path for first write: nothing to merge.
    {
        std::ifstream existing(filePath, std::ios::binary);
        if (!existing.is_open()) {
            bool saved = saveBitmapIndex(
                filePath, graphId, partitionId, latestSnapshotId, windowBitmaps);
            if (saved && mergedEdgeCount != nullptr) {
                *mergedEdgeCount = static_cast<uint64_t>(windowBitmaps.size());
            }
            return saved;
        }
    }

    std::ifstream in(filePath, std::ios::binary);
    if (!in.is_open()) {
        return false;
    }

    std::vector<char> readBuffer(4 * 1024 * 1024);
    in.rdbuf()->pubsetbuf(readBuffer.data(), static_cast<std::streamsize>(readBuffer.size()));

    BitmapFileHeader existingHeader;
    in.read(reinterpret_cast<char*>(&existingHeader), sizeof(BitmapFileHeader));
    if (!in.good()) {
        return false;
    }

    if (std::memcmp(existingHeader.magic, "JGBINDEX", 8) != 0 || existingHeader.version != 1) {
        // Invalid/legacy file content: rebuild index from the current window.
        bool saved = saveBitmapIndex(
            filePath, graphId, partitionId, latestSnapshotId, windowBitmaps);
        if (saved && mergedEdgeCount != nullptr) {
            *mergedEdgeCount = static_cast<uint64_t>(windowBitmaps.size());
        }
        return saved;
    }

    if (existingHeader.graphId != graphId || existingHeader.partitionId != partitionId) {
        // File belongs to another store; rewrite with the current window only.
        bool saved = saveBitmapIndex(
            filePath, graphId, partitionId, latestSnapshotId, windowBitmaps);
        if (saved && mergedEdgeCount != nullptr) {
            *mergedEdgeCount = static_cast<uint64_t>(windowBitmaps.size());
        }
        return saved;
    }

    uint64_t existingEdgeCount = 0;
    in.read(reinterpret_cast<char*>(&existingEdgeCount), sizeof(uint64_t));
    if (!in.good()) {
        return false;
    }

    std::string tempPath = filePath + ".tmp";
    std::ofstream out(tempPath, std::ios::binary | std::ios::trunc);
    if (!out.is_open()) {
        return false;
    }

    std::vector<char> writeBuffer(8 * 1024 * 1024);
    out.rdbuf()->pubsetbuf(writeBuffer.data(), static_cast<std::streamsize>(writeBuffer.size()));

    BitmapFileHeader mergedHeader;
    std::memcpy(mergedHeader.magic, "JGBINDEX", 8);
    mergedHeader.version = 1;
    mergedHeader.graphId = graphId;
    mergedHeader.partitionId = partitionId;
    mergedHeader.latestSnapshotId = latestSnapshotId;
    mergedHeader.edgeCount = 0;
    mergedHeader.timestamp = static_cast<uint64_t>(
        std::chrono::system_clock::now().time_since_epoch().count());
    mergedHeader.flags = 0;
    std::memset(mergedHeader.reserved, 0, 20);

    out.write(reinterpret_cast<const char*>(&mergedHeader), sizeof(BitmapFileHeader));
    uint64_t mergedCount = 0;
    out.write(reinterpret_cast<const char*>(&mergedCount), sizeof(uint64_t));

    // Track window keys that were already merged with existing records.
    std::unordered_set<EdgeKey, typename EdgeKey::Hash> consumedWindowKeys;
    consumedWindowKeys.reserve(windowBitmaps.size());

    for (uint64_t i = 0; i < existingEdgeCount; ++i) {
        std::string sourceId = readString(in);
        std::string destId = readString(in);
        if (!in.good()) {
            out.close();
            std::remove(tempPath.c_str());
            return false;
        }

        uint32_t dataSize = 0;
        in.read(reinterpret_cast<char*>(&dataSize), sizeof(uint32_t));
        if (!in.good()) {
            out.close();
            std::remove(tempPath.c_str());
            return false;
        }

        std::string bitmapData(dataSize, '\0');
        in.read(&bitmapData[0], dataSize);
        if (!in.good()) {
            out.close();
            std::remove(tempPath.c_str());
            return false;
        }

        EdgeKey key(sourceId, destId);
        auto windowIt = windowBitmaps.find(key);

        writeString(out, sourceId);
        writeString(out, destId);

        if (windowIt != windowBitmaps.end()) {
            // Merge existing + current window for this edge.
            EdgeLifespanBitmap existingBitmap = EdgeLifespanBitmap::deserialize(bitmapData);
            EdgeLifespanBitmap mergedBitmap = existingBitmap.unionWith(windowIt->second);
            std::string mergedData = mergedBitmap.serialize();
            uint32_t mergedSize = static_cast<uint32_t>(mergedData.size());
            out.write(reinterpret_cast<const char*>(&mergedSize), sizeof(uint32_t));
            out.write(mergedData.data(), mergedSize);
            consumedWindowKeys.insert(key);
        } else {
            out.write(reinterpret_cast<const char*>(&dataSize), sizeof(uint32_t));
            out.write(bitmapData.data(), dataSize);
        }

        if (!out.good()) {
            out.close();
            std::remove(tempPath.c_str());
            return false;
        }

        mergedCount++;
    }

    // Append window-only edges not present in the existing file.
    for (const auto& pair : windowBitmaps) {
        if (consumedWindowKeys.find(pair.first) != consumedWindowKeys.end()) {
            continue;
        }

        writeString(out, pair.first.sourceId);
        writeString(out, pair.first.destId);

        std::string bitmapData = pair.second.serialize();
        uint32_t dataSize = static_cast<uint32_t>(bitmapData.size());
        out.write(reinterpret_cast<const char*>(&dataSize), sizeof(uint32_t));
        out.write(bitmapData.data(), dataSize);

        if (!out.good()) {
            out.close();
            std::remove(tempPath.c_str());
            return false;
        }

        mergedCount++;
    }

    // Patch header + edge count with final merged count.
    mergedHeader.edgeCount = mergedCount;
    out.seekp(0, std::ios::beg);
    out.write(reinterpret_cast<const char*>(&mergedHeader), sizeof(BitmapFileHeader));
    out.write(reinterpret_cast<const char*>(&mergedCount), sizeof(uint64_t));

    if (!out.good()) {
        out.close();
        std::remove(tempPath.c_str());
        return false;
    }

    out.close();
    in.close();

    if (std::rename(tempPath.c_str(), filePath.c_str()) != 0) {
        std::remove(tempPath.c_str());
        return false;
    }

    if (mergedEdgeCount != nullptr) {
        *mergedEdgeCount = mergedCount;
    }
    return true;
}

template<typename EdgeBitmapMap>
bool TemporalStorePersistence::appendBitmapDeltaWindow(const std::string& baseDir,
                                                       uint32_t graphId,
                                                       uint32_t partitionId,
                                                       uint32_t snapshotId,
                                                       const EdgeBitmapMap& windowBitmaps,
                                                       uint64_t* savedEdgeCount) {
    std::string filePath = generateBitmapDeltaFilePath(baseDir, graphId, partitionId, snapshotId);

    std::string dictionaryPath = generateNodeDictionaryFilePath(baseDir, graphId, partitionId);
    std::vector<std::string> indexToNode;
    std::unordered_map<std::string, uint32_t> nodeToIndex;
    DictionaryLoadStatus dictStatus = loadNodeDictionary(dictionaryPath, graphId, partitionId,
                                                         indexToNode, &nodeToIndex);
    bool usePersistentDictionary = (dictStatus != DictionaryLoadStatus::INVALID);

    if (dictStatus == DictionaryLoadStatus::NOT_FOUND) {
        nodeToIndex.reserve(windowBitmaps.size() * 2 + 1);
        indexToNode.reserve(windowBitmaps.size() * 2 + 1);
    }

    auto getOrAddNodeIndex = [&](const std::string& nodeId) -> uint32_t {
        auto it = nodeToIndex.find(nodeId);
        if (it != nodeToIndex.end()) {
            return it->second;
        }
        uint32_t idx = static_cast<uint32_t>(indexToNode.size());
        nodeToIndex.emplace(nodeId, idx);
        indexToNode.push_back(nodeId);
        return idx;
    };

    bool dictionaryChanged = false;
    for (const auto& pair : windowBitmaps) {
        size_t before = indexToNode.size();
        getOrAddNodeIndex(pair.first.sourceId);
        getOrAddNodeIndex(pair.first.destId);
        if (indexToNode.size() != before) {
            dictionaryChanged = true;
        }
    }

    if (usePersistentDictionary && (dictStatus == DictionaryLoadStatus::NOT_FOUND || dictionaryChanged)) {
        if (!saveNodeDictionaryAtomic(dictionaryPath, graphId, partitionId, indexToNode)) {
            usePersistentDictionary = false;
        }
    }

    if (!usePersistentDictionary) {
        nodeToIndex.clear();
        indexToNode.clear();
        nodeToIndex.reserve(windowBitmaps.size() * 2 + 1);
        indexToNode.reserve(windowBitmaps.size() * 2 + 1);
        for (const auto& pair : windowBitmaps) {
            getOrAddNodeIndex(pair.first.sourceId);
            getOrAddNodeIndex(pair.first.destId);
        }
    }

    std::ofstream file(filePath, std::ios::binary | std::ios::trunc);
    if (!file.is_open()) {
        return false;
    }

    std::vector<char> writeBuffer(4 * 1024 * 1024);
    file.rdbuf()->pubsetbuf(writeBuffer.data(), static_cast<std::streamsize>(writeBuffer.size()));

    BitmapFileHeader header;
    std::memcpy(header.magic, "JGBDELTA", 8);
    header.version = 1;
    header.graphId = graphId;
    header.partitionId = partitionId;
    header.latestSnapshotId = snapshotId;
    header.edgeCount = windowBitmaps.size();
    header.timestamp = static_cast<uint64_t>(
        std::chrono::system_clock::now().time_since_epoch().count());

    bool singleSnapshotDelta = true;
    for (const auto& pair : windowBitmaps) {
        const auto& bitmap = pair.second;
        if (bitmap.countActiveSnapshots() != 1 || !bitmap.contains(snapshotId)) {
            singleSnapshotDelta = false;
            break;
        }
    }

    // Always use dictionary-encoded node IDs in delta files.
    // Prefer the persistent graph-partition dictionary when available.
    header.flags = FLAG_DELTA_DICT_ENCODED;
    if (singleSnapshotDelta) {
        header.flags |= FLAG_DELTA_SINGLE_SNAPSHOT;
    }
    if (usePersistentDictionary) {
        header.flags |= FLAG_DELTA_PERSISTENT_DICT;
    }
    std::memset(header.reserved, 0, 20);
    file.write(reinterpret_cast<const char*>(&header), sizeof(BitmapFileHeader));

    uint64_t edgeCount = windowBitmaps.size();
    file.write(reinterpret_cast<const char*>(&edgeCount), sizeof(uint64_t));

    if (!usePersistentDictionary) {
        uint32_t nodeCount = static_cast<uint32_t>(indexToNode.size());
        file.write(reinterpret_cast<const char*>(&nodeCount), sizeof(uint32_t));
        for (const auto& nodeId : indexToNode) {
            writeString(file, nodeId);
        }
    }

    for (const auto& pair : windowBitmaps) {
        uint32_t sourceIndex = nodeToIndex[pair.first.sourceId];
        uint32_t destIndex = nodeToIndex[pair.first.destId];
        file.write(reinterpret_cast<const char*>(&sourceIndex), sizeof(uint32_t));
        file.write(reinterpret_cast<const char*>(&destIndex), sizeof(uint32_t));

        if (!singleSnapshotDelta) {
            std::string bitmapData = pair.second.serialize();
            uint32_t dataSize = static_cast<uint32_t>(bitmapData.size());
            file.write(reinterpret_cast<const char*>(&dataSize), sizeof(uint32_t));
            file.write(bitmapData.data(), dataSize);
        }
    }

    bool ok = file.good();
    file.close();

    if (ok && savedEdgeCount != nullptr) {
        *savedEdgeCount = edgeCount;
    }
    return ok;
}

bool TemporalStorePersistence::forEachActiveBitmapEdgeAtSnapshot(const std::string& filePath,
                                                                 uint32_t snapshotId,
                                                                 const EdgeHandler& handler) {
    // Legacy path: cumulative bitmap index in a single .ebm file.
    std::ifstream file(filePath, std::ios::binary);
    if (file.is_open()) {
        std::vector<char> readBuffer(4 * 1024 * 1024);
        file.rdbuf()->pubsetbuf(readBuffer.data(), static_cast<std::streamsize>(readBuffer.size()));

        BitmapFileHeader header;
        file.read(reinterpret_cast<char*>(&header), sizeof(BitmapFileHeader));
        if (!file.good()) {
            return false;
        }

        if (std::memcmp(header.magic, "JGBINDEX", 8) == 0 && header.version == 1) {
            uint64_t edgeCount = 0;
            file.read(reinterpret_cast<char*>(&edgeCount), sizeof(uint64_t));
            if (!file.good()) {
                return false;
            }

            for (uint64_t i = 0; i < edgeCount; ++i) {
                std::string sourceId = readString(file);
                std::string destId = readString(file);

                uint32_t dataSize = 0;
                file.read(reinterpret_cast<char*>(&dataSize), sizeof(uint32_t));
                if (!file.good()) {
                    return false;
                }

                std::string bitmapData(dataSize, '\0');
                file.read(&bitmapData[0], dataSize);
                if (!file.good()) {
                    return false;
                }

                EdgeLifespanBitmap bitmap = EdgeLifespanBitmap::deserialize(bitmapData);
                if (bitmap.intersectsRange(0, snapshotId)) {
                    if (!handler(sourceId, destId)) {
                        return true;
                    }
                }
            }

            return true;
        }
    }

    // Delta path: replay graph{G}_part{P}_snap{S}.delta files for S <= snapshotId.
    uint32_t graphId = 0;
    uint32_t partitionId = 0;
    std::string baseDir;
    if (!parseGraphAndPartitionFromBitmapIndexPath(filePath, graphId, partitionId, baseDir)) {
        return false;
    }

    DIR* dir = opendir(baseDir.c_str());
    if (!dir) {
        return false;
    }

    std::vector<std::pair<uint32_t, std::string>> deltaFiles;
    struct dirent* entry;
    while ((entry = readdir(dir)) != nullptr) {
        uint32_t sid = 0;
        std::string filename(entry->d_name);
        if (tryParseSnapshotIdFromDeltaFilename(filename, graphId, partitionId, sid) &&
            sid <= snapshotId) {
            deltaFiles.emplace_back(sid, baseDir + "/" + filename);
        }
    }
    closedir(dir);

    if (deltaFiles.empty()) {
        return false;
    }

    std::sort(deltaFiles.begin(), deltaFiles.end(),
              [](const std::pair<uint32_t, std::string>& left,
                 const std::pair<uint32_t, std::string>& right) {
                  return left.first < right.first;
              });

    for (const auto& deltaFileInfo : deltaFiles) {
        std::ifstream deltaFile(deltaFileInfo.second, std::ios::binary);
        if (!deltaFile.is_open()) {
            continue;
        }

        std::vector<char> deltaReadBuffer(2 * 1024 * 1024);
        deltaFile.rdbuf()->pubsetbuf(deltaReadBuffer.data(),
                                     static_cast<std::streamsize>(deltaReadBuffer.size()));

        BitmapFileHeader deltaHeader;
        deltaFile.read(reinterpret_cast<char*>(&deltaHeader), sizeof(BitmapFileHeader));
        if (!deltaFile.good()) {
            continue;
        }

        if (std::memcmp(deltaHeader.magic, "JGBDELTA", 8) != 0 ||
            deltaHeader.version != 1 ||
            deltaHeader.graphId != graphId ||
            deltaHeader.partitionId != partitionId) {
            continue;
        }

        uint64_t edgeCount = 0;
        deltaFile.read(reinterpret_cast<char*>(&edgeCount), sizeof(uint64_t));
        if (!deltaFile.good()) {
            continue;
        }

        bool dictEncoded = (deltaHeader.flags & FLAG_DELTA_DICT_ENCODED) != 0;
        bool singleSnapshotDelta = (deltaHeader.flags & FLAG_DELTA_SINGLE_SNAPSHOT) != 0;
        bool persistentDictionary = (deltaHeader.flags & FLAG_DELTA_PERSISTENT_DICT) != 0;

        std::vector<std::string> indexToNode;
        if (dictEncoded) {
            if (persistentDictionary) {
                std::string dictionaryPath = generateNodeDictionaryFilePath(baseDir, graphId, partitionId);
                DictionaryLoadStatus dictStatus = loadNodeDictionary(dictionaryPath, graphId, partitionId,
                                                                     indexToNode, nullptr);
                if (dictStatus != DictionaryLoadStatus::OK) {
                    return false;
                }
            } else {
                uint32_t nodeCount = 0;
                deltaFile.read(reinterpret_cast<char*>(&nodeCount), sizeof(uint32_t));
                if (!deltaFile.good()) {
                    continue;
                }

                indexToNode.reserve(nodeCount);
                for (uint32_t i = 0; i < nodeCount; ++i) {
                    indexToNode.push_back(readString(deltaFile));
                    if (!deltaFile.good()) {
                        return false;
                    }
                }
            }
        }

        for (uint64_t i = 0; i < edgeCount; ++i) {
            std::string sourceId;
            std::string destId;

            if (dictEncoded) {
                uint32_t sourceIndex = 0;
                uint32_t destIndex = 0;
                deltaFile.read(reinterpret_cast<char*>(&sourceIndex), sizeof(uint32_t));
                deltaFile.read(reinterpret_cast<char*>(&destIndex), sizeof(uint32_t));
                if (!deltaFile.good()) {
                    return false;
                }
                if (sourceIndex >= indexToNode.size() || destIndex >= indexToNode.size()) {
                    return false;
                }
                sourceId = indexToNode[sourceIndex];
                destId = indexToNode[destIndex];
            } else {
                sourceId = readString(deltaFile);
                destId = readString(deltaFile);
            }

            if (singleSnapshotDelta) {
                if (!handler(sourceId, destId)) {
                    return true;
                }
                continue;
            }

            uint32_t dataSize = 0;
            deltaFile.read(reinterpret_cast<char*>(&dataSize), sizeof(uint32_t));
            if (!deltaFile.good()) {
                return false;
            }

            std::string bitmapData(dataSize, '\0');
            deltaFile.read(&bitmapData[0], dataSize);
            if (!deltaFile.good()) {
                return false;
            }

            EdgeLifespanBitmap bitmap = EdgeLifespanBitmap::deserialize(bitmapData);
            if (bitmap.intersectsRange(0, snapshotId)) {
                if (!handler(sourceId, destId)) {
                    return true;
                }
            }
        }
    }

    return true;
}

template<typename EdgeBitmapMap>
bool TemporalStorePersistence::loadBitmapIndex(
    const std::string& filePath,
    uint32_t& graphId,
    uint32_t& partitionId,
    uint32_t& latestSnapshotId,
    EdgeBitmapMap& edgeBitmaps) {
    using EdgeKey = typename EdgeBitmapMap::key_type;

    std::ifstream file(filePath, std::ios::binary);
    if (!file.is_open()) return false;

    BitmapFileHeader header;
    file.read(reinterpret_cast<char*>(&header), sizeof(BitmapFileHeader));

    if (std::memcmp(header.magic, "JGBINDEX", 8) != 0) return false;
    if (header.version != 1) return false;

    graphId          = header.graphId;
    partitionId      = header.partitionId;
    latestSnapshotId = header.latestSnapshotId;

    uint64_t edgeCount;
    file.read(reinterpret_cast<char*>(&edgeCount), sizeof(uint64_t));

    edgeBitmaps.clear();
    for (uint64_t i = 0; i < edgeCount; ++i) {
        std::string sourceId = readString(file);
        std::string destId   = readString(file);

        uint32_t dataSize;
        file.read(reinterpret_cast<char*>(&dataSize), sizeof(uint32_t));
        std::string bitmapData(dataSize, '\0');
        file.read(&bitmapData[0], dataSize);

        EdgeKey key(sourceId, destId);
        edgeBitmaps[key] = EdgeLifespanBitmap::deserialize(bitmapData);
    }

    file.close();
    return true;
}

// The bitmap templates above are defined here rather than in the header, so
// every map type they are used with must be instantiated explicitly below.
// Using them with another map type fails at link time until a line is added.
using StoreEdgeBitmapMap =
    std::unordered_map<TemporalStore::EdgeKey, EdgeLifespanBitmap, TemporalStore::EdgeKey::Hash>;

template bool TemporalStorePersistence::saveBitmapIndex<StoreEdgeBitmapMap>(
    const std::string&, uint32_t, uint32_t, uint32_t, const StoreEdgeBitmapMap&);
template bool TemporalStorePersistence::mergeBitmapIndexWithWindow<StoreEdgeBitmapMap>(
    const std::string&, uint32_t, uint32_t, uint32_t, const StoreEdgeBitmapMap&, uint64_t*);
template bool TemporalStorePersistence::appendBitmapDeltaWindow<StoreEdgeBitmapMap>(
    const std::string&, uint32_t, uint32_t, uint32_t, const StoreEdgeBitmapMap&, uint64_t*);
template bool TemporalStorePersistence::loadBitmapIndex<StoreEdgeBitmapMap>(
    const std::string&, uint32_t&, uint32_t&, uint32_t&, StoreEdgeBitmapMap&);
