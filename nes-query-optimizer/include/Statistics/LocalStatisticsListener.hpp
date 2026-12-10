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

#include <Listeners/StatisticListener.hpp>

#include <folly/MPMCQueue.h>
#include <folly/Synchronized.h>

#include <Thread.hpp>

namespace NES
{
class LocalStatisticsListener final : public StatisticListener
{
public:
    static std::shared_ptr<LocalStatisticsListener> create();

    void onEvent(SystemEvent event) override;
    void onEvent(Event event) override;

private:
    LocalStatisticsListener() = default;
    void start();
    void run(const std::stop_token& stopToken);

    static constexpr size_t QUEUE_LENGTH = 1024;

    folly::MPMCQueue<Event> events{QUEUE_LENGTH};
    folly::Synchronized<std::unordered_map<PipelineId, size_t>> pipelineStatistics;

    // must be last
    Thread statisticThread;
};


}
