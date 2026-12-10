#pragma once

#include "scheduler.hpp"

#include <chrono>
#include <cstdint>
#include <string>
#include <string_view>

namespace raftsim {
        class Simulator;
}

class raftsim::Simulator {
public:
        [[nodiscard]] bool init(std::string_view scenario_name);
        [[nodiscard]] bool exec();

private:
        class StopEvent;

        enum class DispatchResult
        {
                continue_loop,
                stop_loop,
                failure
        };

        [[nodiscard]] DispatchResult dispatch(const scheduler::Event& event);
        [[nodiscard]] DispatchResult handle_stop(const StopEvent& event);

        std::string scenario_name_;
        std::string network_name_;
        std::uint64_t workload_writes_{};
        std::chrono::milliseconds workload_interval_{};
        std::chrono::milliseconds max_time_{};
        scheduler::Scheduler scheduler_;
        bool initialized_{};
};
