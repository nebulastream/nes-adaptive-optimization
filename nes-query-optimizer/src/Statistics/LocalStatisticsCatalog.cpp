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

#include <Statistics/LocalStatisticsCatalog.hpp>

#include <utility>
#include <ErrorHandling.hpp>

namespace NES
{

LocalStatisticsCatalog::LocalStatisticsCatalog()
    : pipelineProcessedTuples(PIPELINE_BUCKET_SIZE, PIPELINE_BUCKET_COUNT)
    , pipelineProcessedTasks(PIPELINE_BUCKET_SIZE, PIPELINE_BUCKET_COUNT)
    , pipelineProcessingTime(PIPELINE_BUCKET_SIZE, PIPELINE_BUCKET_COUNT)
{
}

void LocalStatisticsCatalog::add(PipelineStatisticType type, PipelineId id, std::chrono::system_clock::time_point timestamp, uint64_t value)
{
    switch (type)
    {
        case PipelineStatisticType::PIPELINE_PROCESSED_TUPLES:
            pipelineProcessedTuples.add(id, timestamp, value);
            break;
        case PipelineStatisticType::PIPELINE_PROCESSED_TASKS:
            pipelineProcessedTasks.add(id, timestamp, value);
            break;
        case PipelineStatisticType::PIPELINE_PROCESSING_TIME:
            pipelineProcessingTime.add(id, timestamp, value);
            break;
    }
}

std::vector<uint64_t> LocalStatisticsCatalog::getBuckets(const PipelineStatisticType type, const PipelineId id) const
{
    switch (type)
    {
        case PipelineStatisticType::PIPELINE_PROCESSED_TUPLES:
            return pipelineProcessedTuples.getBuckets(id);
        case PipelineStatisticType::PIPELINE_PROCESSED_TASKS:
            return pipelineProcessedTasks.getBuckets(id);
        case PipelineStatisticType::PIPELINE_PROCESSING_TIME:
            return pipelineProcessingTime.getBuckets(id);
    }
    std::unreachable();
}

}
