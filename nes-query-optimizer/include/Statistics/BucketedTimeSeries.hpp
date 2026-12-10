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

#include <cstdint>
#include <vector>

#include <folly/Synchronized.h>

namespace NES
{
class BucketedTimeSeries
{
public:
    BucketedTimeSeries(uint64_t bucketSize, uint64_t bucketCount);

    void addValue(uint64_t ts, uint64_t value);

    [[nodiscard]] std::vector<uint64_t> getValues() const;
    [[nodiscard]] std::string toString() const;


private:
    struct State
    {
        std::vector<uint64_t> values;
        uint64_t offset = 0;
        uint64_t start = 0;
        uint64_t end = 0;
    };

    folly::Synchronized<State> state;
    uint64_t bucketSize;
    uint64_t bucketCount;
};
}
