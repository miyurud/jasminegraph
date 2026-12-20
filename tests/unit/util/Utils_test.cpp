/**
Copyright 2024 JasmineGraph Team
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

#include "../../../src/util/Utils.h"

#include "gtest/gtest.h"

std::string testSample =
    "apiVersion: v1\n"
    "kind: Pod\n"
    "metadata:\n"
    "  labels:\n"
    "    service: <name>\n"
    "spec:\n"
    "  containers:\n"
    "    - name: <name>";

TEST(UtilsTest, TestGetJasmineGraphProperty) {
    ASSERT_EQ(Utils::getJasmineGraphProperty("org.jasminegraph.server.host"), "172.28.5.7");
}

TEST(UtilsTest, TestMetricFreshness) {
    const std::time_t now = 1000;
    EXPECT_TRUE(Utils::isMetricFresh("900", now, 120));
    EXPECT_FALSE(Utils::isMetricFresh("879", now, 120));
    EXPECT_FALSE(Utils::isMetricFresh("1001", now, 120));
    EXPECT_FALSE(Utils::isMetricFresh("invalid", now, 120));
    EXPECT_FALSE(Utils::isMetricFresh("900", now, -1));
}

TEST(UtilsTest, TestGetFileContentAsString) {
    auto actual = Utils::getFileContentAsString(TEST_RESOURCE_DIR "sample.yaml");
    ASSERT_EQ(testSample, actual);
}

TEST(UtilsTest, TestReplaceAll) {
    std::string expected =
        "apiVersion: v1\n"
        "kind: Pod\n"
        "metadata:\n"
        "  labels:\n"
        "    service: jasminegraph\n"
        "spec:\n"
        "  containers:\n"
        "    - name: jasminegraph";
    std::string actual = Utils::replaceAll(testSample, "<name>", "jasminegraph");
    ASSERT_EQ(actual, expected);
}

TEST(UtilsTest, TestWriteFileContent) {
    Utils::writeFileContent(TEST_RESOURCE_DIR "temp/sample.yaml", testSample);
    std::string actual = Utils::getFileContentAsString(TEST_RESOURCE_DIR "temp/sample.yaml");
    ASSERT_EQ(actual, testSample);
}

TEST(UtilsTest, TestGetJsonStringFromYamlFile) {
    std::string expected =
        R"({"apiVersion":"v1","kind":"Pod","metadata":{"labels":{"service":"<name>"}},"spec":{"containers":[{"name":"<name>"}]}})";
    std::string actual = Utils::getJsonStringFromYamlFile(TEST_RESOURCE_DIR "sample.yaml");
    ASSERT_EQ(actual, expected);
}
