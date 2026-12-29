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

#include <cstdlib>
#include <string>

#include "gtest/gtest.h"
#include "../../../src/vectorstore/FaissIndex.h"

class FaissIndexTest : public ::testing::Test {
 protected:
    void SetUp() override {
        // The factory caches indexes by path and saves them at process exit.
        std::string directory = testing::TempDir() + "jasminegraph-faiss-XXXXXX";
        ASSERT_NE(mkdtemp(directory.data()), nullptr);
        index = FaissIndex::getInstance(2, directory + "/vectors");
    }

private:
    FaissIndex* index = nullptr;  // Owned by the FaissIndex factory.
};

TEST_F(FaissIndexTest, EmptyIndexReturnsNoNeighbors) {
    EXPECT_TRUE(index->search({0.0f, 0.0f}, 5).empty());
}

TEST_F(FaissIndexTest, SkipsPaddingAndPreservesNeighborOrderAndDistances) {
    const auto farId = index->add({3.0f, 4.0f}, "far");
    const auto nearId = index->add({1.0f, 0.0f}, "near");

    const auto results = index->search({0.0f, 0.0f}, 5);

    ASSERT_EQ(results.size(), 2u);
    EXPECT_EQ(results[0].first, nearId);
    EXPECT_FLOAT_EQ(results[0].second, 1.0f);
    EXPECT_EQ(results[1].first, farId);
    EXPECT_FLOAT_EQ(results[1].second, 25.0f);
}

TEST_F(FaissIndexTest, LimitsResultsToRequestedCount) {
    const auto firstId = index->add({1.0f, 0.0f}, "first");
    index->add({2.0f, 0.0f}, "second");

    const auto results = index->search({0.0f, 0.0f}, 1);

    ASSERT_EQ(results.size(), 1u);
    EXPECT_EQ(results.front().first, firstId);
}
