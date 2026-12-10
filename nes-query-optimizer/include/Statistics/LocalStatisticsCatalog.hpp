/*
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

        https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
*/

#pragma once

#include <Identifiers/Identifiers.hpp>
#include <Statistics/KeyedTimeSeries.hpp>

namespace NES
{

class LocalStatisticsCatalog
{
public:
    static constexpr uint64_t PIPELINE_BUCKET_SIZE = 1'000'000'000; /// 1 second
    static constexpr uint64_t PIPELINE_BUCKET_COUNT = 10;

    enum class PipelineStatisticType : uint8_t
    {
        PIPELINE_PROCESSED_TUPLES,
        PIPELINE_PROCESSED_TASKS,
        PIPELINE_PROCESSING_TIME,
    };

    LocalStatisticsCatalog();

    void add(PipelineStatisticType type, PipelineId id, std::chrono::system_clock::time_point timestamp, uint64_t value);
    std::vector<uint64_t> getBuckets(PipelineStatisticType type, PipelineId id) const;

private:
    KeyedTimeSeries<PipelineId> pipelineProcessedTuples;
    KeyedTimeSeries<PipelineId> pipelineProcessedTasks;
    KeyedTimeSeries<PipelineId> pipelineProcessingTime;
};


}
