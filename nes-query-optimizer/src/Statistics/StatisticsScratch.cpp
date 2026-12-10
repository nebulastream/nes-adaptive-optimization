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

#include <chrono>
#include <iostream>

#include <Statistics/BucketedTimeSeries.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>

int main()
{
    NES::BucketedTimeSeries stats{10, 10};

    stats.addValue(1090, 1);
    stats.addValue(1091, 1);
    stats.addValue(1080, 1);
    stats.addValue(1081, 1);
    stats.addValue(1070, 1);
    stats.addValue(1071, 1);
    stats.addValue(1060, 1);
    stats.addValue(1061, 1);
    stats.addValue(1050, 1);
    stats.addValue(1051, 1);
    stats.addValue(1040, 1);
    stats.addValue(1041, 1);
    stats.addValue(1030, 1);
    stats.addValue(1031, 1);
    stats.addValue(1020, 1);
    stats.addValue(1021, 1);
    stats.addValue(1010, 1);
    stats.addValue(1011, 1);
    stats.addValue(1000, 1);
    stats.addValue(1001, 1);

    std::cout << fmt::format("[{}]\n", fmt::join(stats.getValues(), "],["));

    stats.addValue(1140, 1);
    stats.addValue(1145, 1);
    stats.addValue(1130, 1);
    stats.addValue(1120, 1);
    stats.addValue(1110, 1);

    std::cout << fmt::format("[{}]\n", fmt::join(stats.getValues(), "],["));

    std::cout << "done\n";
    return 0;
}
