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
            auto taskExecutionComplete = std::get<TaskExecutionComplete>(event);

            auto statistics = pipelineStatistics.wlock();

            if (auto itr = statistics->find(taskExecutionComplete.pipelineId); itr != statistics->end())
            {
                itr->second += taskExecutionComplete.numberOfTuples;
                NES_DEBUG(
                    "pipelineStatistic. pipelineId: {}, processedTuplesDelta: {}, total: {}",
                    taskExecutionComplete.pipelineId,
                    taskExecutionComplete.numberOfTuples,
                    itr->second);
            }
            else
            {
                statistics->emplace(taskExecutionComplete.pipelineId, taskExecutionComplete.numberOfTuples);
            }
        }
    }
}

}
