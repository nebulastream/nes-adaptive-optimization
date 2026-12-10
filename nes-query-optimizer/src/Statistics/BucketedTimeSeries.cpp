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


#include <Statistics/BucketedTimeSeries.hpp>

#include <fmt/format.h>
#include <fmt/ranges.h>

#include <ErrorHandling.hpp>

namespace NES
{

BucketedTimeSeries::BucketedTimeSeries(const uint64_t bucketSize, const uint64_t bucketCount)
    : bucketSize(bucketSize), bucketCount(bucketCount)
{
    if (bucketCount == 0)
    {
        throw UnknownException("bucketCount cannot be 0");
    }
    if (bucketSize == 0)
    {
        throw UnknownException("bucketSize cannot be 0");
    }

    state->end = bucketSize * bucketCount;
    state->start = 0;

    state->values.reserve(bucketCount);
    for (uint64_t i = 0; i < bucketCount; i++)
    {
        state->values.push_back(0);
    }
}

void BucketedTimeSeries::addValue(const uint64_t ts, const size_t value)
{
    auto s = state.wlock();
    if (ts < s->start)
    {
        return;
    }

    if (ts >= s->end)
    {
        const auto newWindows = ((ts - s->end) / bucketSize) + 1;

        s->end = s->end + (newWindows * bucketSize);
        s->start = s->end - (bucketSize * bucketCount);

        for (uint64_t i = 0; i < std::min(newWindows, bucketCount); i++)
        {
            s->values.at((s->offset + i) % bucketCount) = 0;
        }
        s->offset = (s->offset + newWindows) % bucketCount;
    }

    const auto index = (ts - s->start) / bucketSize;
    const auto actualIndex = (s->offset + index) % bucketCount;

    s->values.at(actualIndex) += value;
}

std::vector<uint64_t> BucketedTimeSeries::getValues() const
{
    const auto copy = state.copy();

    std::vector<uint64_t> out;
    out.reserve(bucketCount);
    for (uint64_t i = 0; i < bucketCount; i++)
    {
        out.push_back(copy.values.at((copy.offset + i) % bucketCount));
    }
    return out;
}

std::string BucketedTimeSeries::toString() const
{
    const auto rLock = state.rlock();
    return fmt::format(
        "start: {}, end: {}, offset: {}, values: [{}]", rLock->start, rLock->end, rLock->offset, fmt::join(rLock->values, "],["));
}

}
