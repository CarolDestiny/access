#pragma once

#include "node_state.hpp"
#include "scheduler.hpp"
#include "types.hpp"

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace raftsim::events {
        struct ClientWriteSuccess;
        struct ClientWriteRedirect;
        enum class ClientWriteFailure : std::uint8_t;
        using ClientWriteResult = std::variant<ClientWriteSuccess, ClientWriteRedirect, ClientWriteFailure>;

        class ClientWriteEvent;
        class ClientWriteResponseEvent;

        inline constexpr NodeId default_client_node = 0;

        [[nodiscard]] bool send_client_write(
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed,
                NodeId target_id,
                std::uint64_t request_id,
                std::string command,
                NodeId client_node = default_client_node,
                std::optional<std::uint64_t> redirected_term = std::nullopt
        );
        [[nodiscard]] bool handle_client_write(const scheduler::Event& event);
        [[nodiscard]] bool handle_client_write_response(const scheduler::Event& event);
        [[nodiscard]] bool respond_to_pending_client_writes(const scheduler::Event& event, NodeId server_id);
}

struct raftsim::events::ClientWriteSuccess {};

struct raftsim::events::ClientWriteRedirect {
        NodeId leader_id;
        std::uint64_t term;
        std::string command;
};

enum class raftsim::events::ClientWriteFailure : std::uint8_t
{
        leader_unknown,
        stale_redirect,
        leadership_lost
};

class raftsim::events::ClientWriteEvent final : public raftsim::scheduler::Event {
public:
        ClientWriteEvent(
                raftsim::scheduler::SimTime at,
                raftsim::NodeId target_id,
                std::uint64_t request_id,
                std::string command,
                raftsim::scheduler::Scheduler& scheduler,
                std::vector<raftsim::NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed,
                raftsim::NodeId client_node = default_client_node,
                std::optional<std::uint64_t> redirected_term = std::nullopt
        );

        const raftsim::NodeId target_id;
        const std::uint64_t request_id;
        const std::string command;
        const raftsim::NodeId client_node;
        const std::optional<std::uint64_t> redirected_term;
};

class raftsim::events::ClientWriteResponseEvent final : public raftsim::scheduler::Event {
public:
        ClientWriteResponseEvent(
                raftsim::scheduler::SimTime at,
                const raftsim::scheduler::Event& context,
                raftsim::NodeId server_id,
                raftsim::NodeId client_node,
                std::uint64_t request_id,
                ClientWriteResult result,
                std::string retry_command = {}
        );

        const raftsim::NodeId server_id;
        const raftsim::NodeId client_node;
        const std::uint64_t request_id;
        const ClientWriteResult result;
        const std::string retry_command;
};
