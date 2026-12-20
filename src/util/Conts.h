/**
Copyright 2019 JasmineGraph Team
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

#ifndef JASMINEGRAPH_CONTS_H
#define JASMINEGRAPH_CONTS_H

#include <atomic>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

extern int highestPriority;
extern std::atomic<int> highPriorityTaskCount;
extern std::atomic<int> workerHighPriorityTaskCount;
extern bool workerResponded;
extern std::vector<std::string> highPriorityGraphList;
extern std::mutex processStatusMutex;
extern std::mutex responseVectorMutex;
extern bool isStatCollect;
extern bool isCalibrating;
extern std::vector<std::string> loadAverageVector;
extern std::unordered_map<int, int> aggregateWeightMap;

struct ProcessInfo {
    int id;
    std::string graphId;
    std::string processName;
    long sleepTime;
    long startTimestamp;
    int priority;
    std::vector<std::string> workerList;
};

struct ResourceUsageInfo {
    std::string elapsedTime;
    std::string loadAverage;
    std::string memoryUsage;
};

extern std::set<ProcessInfo> processData;
extern std::map<std::string, std::vector<ResourceUsageInfo>> resourceUsageMap;

class Conts {
 public:
    std::string BATCH_UPLOAD_FILE_LIST = "conf/batch-upload.txt";
    std::string JASMINEGRAPH_SERVER_PROPS_FILE = "conf/acacia-server.properties";
    std::string JASMINEGRAPH_SERVER_PUBLIC_HOSTS_FILE = "machines_public.txt";
    std::string JASMINEGRAPH_SERVER_PRIVATE_HOSTS_FILE = "machines.txt";
        static std::string LOW_LEVEL_CHUNK_SEPERATOR;
        static std::string HIGH_LEVEL_CHUNK_SEPERATOR;
    static const int SEMANTIC_LOWER_THRESHOLD;
    static const int TIME_ELAPSED_LOWER_BOUND_SECONDS;
    static const int TOP_RELEVANT_INFORMATION_COUNT;
    static const int TIME_PERIOD_OF_META_DATA_UPDATE_TO_MASTER_SECS;
    static const int TUPLE_SIZE_DEFAULT;
    static const int TUPLE_SIZE_WITH_WHEN_AND_WHERE_FIELD;
    static const int TUPLE_SIZE_WITH_ONLY_WHEN_FIELD;
    static const int LLM_MAX_TRY;
    static const int LLM_RETRY_SLEEP_TIME_S;
    static std::string JASMINEGRAPH_EXECUTABLE;
    static std::string JASMINEGRAPH_HOME;
    static std::string GRAPH_TYPE_RDF;
    static std::string GRAPH_TYPE_NORMAL;
    static std::string GRAPH_TYPE_NORMAL_REFORMATTED;
    static std::string DEFAULT_PARTITION_COUNT;
    static std::string GRAPH_WITH_TEXT_ATTRIBUTES;
    static std::string GRAPH_WITH_JSON_ATTRIBUTES;
    static std::string GRAPH_WITH_XML_ATTRIBUTES;
    static std::string DIRECTED;
    static std::string UNDIRECTED;
    static std::string TEMP_GRAPH_FILE_PATH;
    static std::string CARRIAGE_RETURN_NEW_LINE;
    static std::string
        GRAPH_WITH_ATTRIBUTES;  // To identify that there are additional attribute files to be uploaded through workers
    static std::string KAFKA_GROUP_ID;
    struct GRAPH_WITH {
        static std::string TEXT_ATTRIBUTES;  // Graph is uploaded with edge list and a plain text attribute file
        static std::string JSON_ATTRIBUTES;  // Graph is uploaded with edge list and a JSON formatted attribute file
        static std::string XML_ATTRIBUTES;   // Graph is uploaded with edge list and a XML formatted attribute file
    };

    int JASMINEGRAPH_PARTITION_INDEX_PORT;
    static int JASMINEGRAPH_UI_FRONTEND_PORT;
    static int JASMINEGRAPH_FRONTEND_PORT;
    static int JASMINEGRAPH_BACKEND_PORT;
    static int JASMINEGRAPH_VERTEXCOUNTER_PORT;
    static int JASMINEGRAPH_INSTANCE_PORT;
    static int JASMINEGRAPH_INSTANCE_DATA_PORT;
    static int JASMINEGRAPH_RUNTIME_PROFILE_MASTER;
    static int JASMINEGRAPH_RUNTIME_PROFILE_WORKER;
    static int JASMINEGRAPH_WORKER_ACKNOWLEDGEMENT_TIMEOUT;
    static int COMPOSITE_CENTRAL_STORE_WORKER_THRESHOLD;
    static int NUMBER_OF_COMPOSITE_CENTRAL_STORES;
    static int RDF_NUM_OF_ATTRIBUTES;
    static int MAX_SLA_CALIBRATE_ATTEMPTS;
    static int LOAD_AVG_COLLECTING_GAP;
    static double LOAD_AVG_THREASHOLD;

    static int GRAPH_TYPE_TEXT;

    static int MAX_FE_SESSIONS;

    static int DEFAULT_THREAD_PRIORITY;
    static int HIGH_PRIORITY_DEFAULT_VALUE;

    static int THREAD_SLEEP_TIME;  // Thread sleep time in milliseconds
    static int MAX_HIGH_PRIORIY_TASKS;

    static int SCHEDULER_SLEEP_TIME;
    static int STREAMING_STRAIN_GAP;
    static const int NUMBER_OF_PARTITION_DATA;
    struct GRAPH_STATUS {
        static const int LOADING;  // Graph partitions are being uploaded
        static const int STREAMING;
        static const int
            OPERATIONAL;  // Graph is uploaded and all its partitions are accessible in the current hosts setting
        static const int DELETING;        // Graph partitions are being deleted
        static const int NON_OPERATIONAL;  // Graph is uploaded but some partitions of it are not accessible with the
                                          // current set of active hosts
    };

    struct TRAIN_STATUS {
        static const std::string TRAINED;
        static const std::string NOT_TRAINED;
    };

    struct FLAGS {
        static const std::string GRAPH_ID;
        static const std::string LEARNING_RATE;
        static const std::string BATCH_SIZE;
        static const std::string VALIDATE_ITER;
        static const std::string EPOCHS;
        static const std::string MODEL_ID;
    };

    static const int WORKER_METRIC_MAX_AGE_SECONDS;

    struct SLA_CATEGORY {
        static const std::string LATENCY;
    };

    struct PARAM_KEYS {
        static const std::string ERROR_MESSAGE;
        static const std::string MASTER_IP;
        static const std::string GRAPH_ID;
        static const std::string MODE;
        static const std::string PARTITION;
        static const std::string PRIORITY;
        static const std::string ALPHA;
        static const std::string ITERATION;
        static const std::string TRIANGLE_COUNT;
        static const std::string STREAMING_TRIANGLE_COUNT;
        static const std::string PAGE_RANK;
        static const std::string CAN_CALIBRATE;
        static const std::string CATEGORY;
        static const std::string QUEUE_TIME;
        static const std::string GRAPH_SLA;
        static const std::string IS_CALIBRATING;
        static const std::string AUTO_CALIBRATION;
        static const std::string NO_OF_PARTITIONS;
        static const std::string CONN_FILE_DESCRIPTOR;
        static const std::string LOOP_EXIT_POINTER;

        struct CYPHER_QUERY {
            static const std::string QUERY_STRING;
        };
    };

    struct HDFS {
        static const int EDGE_SEPARATION_LAYER_THREAD_COUNT;
    };
};

inline bool operator<(const ProcessInfo& lhs, const ProcessInfo& rhs) { return lhs.id < rhs.id; }

#endif  // JASMINEGRAPH_CONTS_H
