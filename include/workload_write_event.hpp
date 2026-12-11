#pragma once

#include "node_state.hpp"
#include "scheduler.hpp"
#include "types.hpp"

#include <chrono>
#include <cstdint>
#include <span>
#include <string>
#include <vector>

namespace raftsim::events {
        enum class WorkloadTarget;
        class WorkloadWriteEvent;
}

enum class raftsim::events::WorkloadTarget
{
        current_leader,
        random_follower,
        random_node
};

namespace raftsim::events {

        [[nodiscard]] bool send_workload_write(
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed,
                scheduler::SimTime at,
                std::uint64_t request_id,
                std::string command,
                WorkloadTarget target = WorkloadTarget::current_leader
        );
        [[nodiscard]] bool handle_workload_write(const scheduler::Event& event);
        [[nodiscard]] bool handle_workload_write(
                const scheduler::Event& event,
                std::span<const NodeId> live_nodes,
                NodeId client_node
        );
}

class raftsim::events::WorkloadWriteEvent final : public raftsim::scheduler::Event {
public:
        WorkloadWriteEvent(
                raftsim::scheduler::SimTime at,
                std::uint64_t request_id,
                std::string command,
                raftsim::events::WorkloadTarget target,
                raftsim::scheduler::Scheduler& scheduler,
                std::vector<raftsim::NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed
        );

        const std::uint64_t request_id;
        const std::string command;
        const WorkloadTarget target;
};
