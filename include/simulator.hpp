#pragma once

#include "election_timeout_event.hpp"
#include "node_state.hpp"
#include "scheduler.hpp"
#include "types.hpp"

#include <chrono>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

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
        [[nodiscard]] DispatchResult handle_election_timeout(const events::ElectionTimeoutEvent& event);

        [[nodiscard]] bool schedule_election_timeout(NodeId node, std::uint64_t generation);

        std::string scenario_name_;
        std::string network_name_;
        std::uint64_t workload_writes_{};
        std::chrono::milliseconds workload_interval_{};
        std::chrono::milliseconds max_time_{};
        scheduler::Scheduler scheduler_;
        std::chrono::milliseconds election_timeout_min_{};
        std::chrono::milliseconds election_timeout_max_{};
        std::uint64_t seed_{};
        std::vector<NodeState> nodes_;
        bool initialized_{};
};
