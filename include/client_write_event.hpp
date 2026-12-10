#pragma once

#include "node_state.hpp"
#include "scheduler.hpp"
#include "types.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace raftsim::events {
        class ClientWriteEvent;

        [[nodiscard]] bool send_client_write(
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                NodeId leader_id,
                std::uint64_t request_id,
                std::string command
        );
        [[nodiscard]] bool handle_client_write(const scheduler::Event& event);
}

class raftsim::events::ClientWriteEvent final : public raftsim::scheduler::Event {
public:
        ClientWriteEvent(
                raftsim::scheduler::SimTime at,
                raftsim::NodeId leader_id,
                std::uint64_t request_id,
                std::string command,
                raftsim::scheduler::Scheduler& scheduler,
                std::vector<raftsim::NodeState>& nodes
        ) noexcept;

        const raftsim::NodeId leader_id;
        const std::uint64_t request_id;
        const std::string command;
};
