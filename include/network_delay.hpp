#pragma once

#include "types.hpp"

#include <chrono>
#include <random>
#include <string_view>

namespace raftsim::network_delay {
        [[nodiscard]] bool delivery_delay(
                std::string_view network,
                NodeId from,
                NodeId to,
                std::mt19937_64& random,
                std::chrono::milliseconds& out
        );
}
