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

#include <Rules/RuleManager.hpp>
#include <Runtime/NodeEngine.hpp>

namespace NES
{

class LocalStatisticsCatalog
{
public:
    LocalStatisticsCatalog();

    std::optional<int64_t> getOperatorStatistics(QueryId queryId, OperatorId operatorId) const;
    void setOperatorStatistics(QueryId queryId, OperatorId operatorId, int64_t value);

    void addPipelineStatistics(PipelineId pipelineId, int64_t value);

private:
    std::unordered_map<QueryId, std::unordered_map<OperatorId, int64_t>> statistics;
    folly::Synchronized<std::unordered_map<PipelineId, size_t>> pipelineStatistics;
};

}
