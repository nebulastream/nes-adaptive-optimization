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

#include <Statistics/LocalStatisticsListener.hpp>

#include <Statistics/LocalStatisticsCatalog.hpp>
#include <Util/Pointers.hpp>
#include <ErrorHandling.hpp>

namespace NES
{
constexpr uint64_t READ_RETRY_MS = 100;

std::shared_ptr<LocalStatisticsListener> LocalStatisticsListener::create(SharedPtr<LocalStatisticsCatalog> catalog)
{
    auto listener = std::shared_ptr<LocalStatisticsListener>(new LocalStatisticsListener(std::move(catalog)));
    listener->start();
    return listener;
}

void LocalStatisticsListener::onEvent(Event event)
{
    if (!events.writeIfNotFull(std::move(event)))
    {
        NES_DEBUG("LocalStatisticsListener queue is full");
    }
}

LocalStatisticsListener::LocalStatisticsListener(SharedPtr<LocalStatisticsCatalog> catalog) : catalog(std::move(catalog))
{
}

void LocalStatisticsListener::onEvent(SystemEvent /*event*/)
{
}

void LocalStatisticsListener::start()
{
    this->statisticThread = Thread("optimizer-statistics", [this](const std::stop_token& token) { run(token); });
}

void LocalStatisticsListener::run(const std::stop_token& stopToken)
{
    while (!stopToken.stop_requested())
    {
        Event event;
        if (!events.tryReadUntil(std::chrono::high_resolution_clock::now() + std::chrono::milliseconds(READ_RETRY_MS), event))
        {
            continue;
        }

        if (std::holds_alternative<TaskExecutionComplete>(event))
        {
            const auto taskExecutionComplete = std::get<TaskExecutionComplete>(event);

            catalog->add(
                LocalStatisticsCatalog::PipelineStatisticType::PIPELINE_PROCESSED_TUPLES,
                taskExecutionComplete.pipelineId,
                taskExecutionComplete.timestamp,
                taskExecutionComplete.numberOfTuples);
            catalog->add(
                LocalStatisticsCatalog::PipelineStatisticType::PIPELINE_PROCESSED_TASKS,
                taskExecutionComplete.pipelineId,
                taskExecutionComplete.timestamp,
                1);

            const auto processingTime
                = taskExecutionComplete.timestamp.time_since_epoch().count() - taskExecutionComplete.start.time_since_epoch().count();
            catalog->add(
                LocalStatisticsCatalog::PipelineStatisticType::PIPELINE_PROCESSING_TIME,
                taskExecutionComplete.pipelineId,
                taskExecutionComplete.timestamp,
                processingTime);
        }
    }
}

}
