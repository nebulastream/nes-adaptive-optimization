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
#include <folly/Synchronized.h>

#include <Statistics/BucketedTimeSeries.hpp>

namespace NES
{

template <class Key>
class KeyedTimeSeries
{
public:
    KeyedTimeSeries(const uint64_t bucketSize, const uint64_t bucketCount) : bucketSize(bucketSize), bucketCount(bucketCount) { }

    void add(Key key, std::chrono::system_clock::time_point timestamp, size_t value)
    {
        {
            auto rLock = series.rlock();

            auto itr = rLock->find(key);
            if (itr != rLock->end())
            {
                itr->second->addValue(timestamp.time_since_epoch().count(), value);
                return;
            }
        }

        auto wLock = series.wlock();
        auto [inserted, _] = wLock->try_emplace(key, std::make_unique<BucketedTimeSeries>(bucketSize, bucketCount));

        inserted->second->addValue(timestamp.time_since_epoch().count(), value);
    }

    [[nodiscard]] std::vector<uint64_t> getBuckets(Key key) const
    {
        auto rLock = series.rlock();

        if (auto itr = rLock->find(key); itr != rLock->end())
        {
            return itr->second->getValues();
        }

        /// Maybe explicit error handling?
        return {};
    }

    [[nodiscard]] std::string toString(Key key) const
    {
        auto rLock = series.rlock();

        if (auto itr = rLock->find(key); itr != rLock->end())
        {
            return itr->second->toString();
        }


        return "NF";
    }

private:
    folly::Synchronized<std::unordered_map<Key, std::unique_ptr<BucketedTimeSeries>>> series;
    uint64_t bucketSize;
    uint64_t bucketCount;
};

}
