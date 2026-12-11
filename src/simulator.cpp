#include "simulator.hpp"

#include "append_entries_event.hpp"
#include "client_write_event.hpp"
#include "config.hpp"
#include "election_timeout_event.hpp"
#include "node_state.hpp"
#include "raft_validator.hpp"
#include "request_vote_event.hpp"
#include "workload_write_event.hpp"

#include <algorithm>
#include <iostream>
#include <memory>
#include <numeric>

namespace raftsim {
        class Simulator::StopEvent final : public scheduler::Event {
        public:
                explicit StopEvent(scheduler::SimTime at) noexcept : Event{scheduler::EventId::stop, at}
                {
                }
        };

        bool Simulator::init(std::string_view scenario_name)
        {
                initialized_ = false;
                std::string_view network_name;
                std::uint64_t workload_writes{};
                std::chrono::milliseconds workload_interval{};
                std::chrono::milliseconds max_time{};
                std::chrono::milliseconds election_timeout_min{};
                std::chrono::milliseconds election_timeout_max{};
                std::uint64_t seed{};
                int node_count{};

                if (!config::get_scenario_network(scenario_name, network_name) || !config::get_workload_writes(scenario_name, workload_writes) || !config::get_workload_interval(scenario_name, workload_interval) || !config::get_max_time(scenario_name, max_time) || !config::get_election_timeout_range(election_timeout_min, election_timeout_max) || !config::get_seed(seed) || !config::get_node_count(node_count))
                {
                        return false;
                }

                scenario_name_ = scenario_name;
                network_name_ = network_name;
                workload_writes_ = workload_writes;
                workload_interval_ = workload_interval;
                max_time_ = max_time;
                election_timeout_min_ = election_timeout_min;
                election_timeout_max_ = election_timeout_max;
                seed_ = seed;
                scheduler_ = scheduler::Scheduler{};
                nodes_.assign(static_cast<std::size_t>(node_count), NodeState{});
                expected_commands_.clear();
                deferred_writes_.clear();

                for (NodeId node = 0; node < node_count; ++node)
                {
                        if (!events::send_election_timeout(scheduler_, nodes_, network_name_, election_timeout_min_, election_timeout_max_, seed_, node, nodes_[static_cast<std::size_t>(node)].election_timer_generation()))
                        {
                                return false;
                        }
                }

                for (std::uint64_t request_id = 0; request_id < workload_writes_; ++request_id)
                {
                        const auto at = workload_interval_ * static_cast<std::chrono::milliseconds::rep>(request_id + 1);
                        expected_commands_.push_back("write-" + std::to_string(request_id));
                        if (!events::send_workload_write(scheduler_, nodes_, network_name_, election_timeout_min_, election_timeout_max_, seed_, at, request_id, expected_commands_.back()))
                        {
                                return false;
                        }
                }

                auto stop_event = std::make_unique<StopEvent>(max_time_);
                if (!scheduler_.schedule(std::move(stop_event)))
                {
                        return false;
                }

                initialized_ = true;
                return true;
        }

        bool Simulator::exec(RaftValidationResult& out)
        {
                if (!initialized_)
                {
                        return false;
                }
                initialized_ = false;
                RaftValidator validator;

                scheduler::EventPtr event;
                while (scheduler_.pop_next(event))
                {
                        bool stop{};
                        if (!dispatch(*event, stop) || !validator.observe(nodes_))
                        {
                                return false;
                        }
                        if (stop)
                        {
                                std::vector<NodeId> live_nodes(nodes_.size());
                                std::iota(live_nodes.begin(), live_nodes.end(), NodeId{0});
                                return validator.validate(nodes_, live_nodes, expected_commands_, out);
                        }
                }

                std::cerr << "Event queue became empty before the stop event\n";
                return false;
        }

        bool Simulator::dispatch(const scheduler::Event& event, bool& stop_out)
        {
                stop_out = false;
                switch (event.id)
                {
                        case scheduler::EventId::stop:
                                stop_out = handle_stop(event);
                                return stop_out;
                        case scheduler::EventId::election_timeout:
                                return events::handle_election_timeout(event);
                        case scheduler::EventId::request_vote_request:
                        case scheduler::EventId::request_vote_response:
                                return events::handle_request_vote(event);
                        case scheduler::EventId::append_entries_request:
                                return handle_append_entries_request(event);
                        case scheduler::EventId::append_entries_response:
                                return events::handle_append_entries(event);
                        case scheduler::EventId::heartbeat_timeout:
                                return handle_heartbeat_timeout(event);
                        case scheduler::EventId::client_write:
                                return events::handle_client_write(event);
                        case scheduler::EventId::client_write_response:
                                return handle_client_write_response(event);
                        case scheduler::EventId::workload_write:
                                return handle_workload_write(event);
                }

                std::cerr << "Unknown event id\n";
                return false;
        }

        bool Simulator::handle_append_entries_request(const scheduler::Event& event)
        {
                if (!events::handle_append_entries(event))
                {
                        return false;
                }

                const auto& request = static_cast<const events::AppendEntriesRequestEvent&>(event);
                if (deferred_writes_.empty() || request.follower_id != events::default_client_node)
                {
                        return true;
                }
                const auto& client_node = nodes_[events::default_client_node];
                if (client_node.current_term() != request.term || client_node.leader_hint() != request.leader_id)
                {
                        return true;
                }
                return retry_deferred_writes(request.leader_id, request.term);
        }

        bool Simulator::handle_heartbeat_timeout(const scheduler::Event& event)
        {
                if (!events::handle_heartbeat_timeout(event))
                {
                        return false;
                }

                const auto& heartbeat = static_cast<const events::HeartbeatTimeoutEvent&>(event);
                if (deferred_writes_.empty() || heartbeat.leader_id != events::default_client_node)
                {
                        return true;
                }
                return retry_deferred_writes(heartbeat.leader_id, heartbeat.term);
        }

        bool Simulator::handle_client_write_response(const scheduler::Event& event)
        {
                if (!events::handle_client_write_response(event))
                {
                        return false;
                }

                const auto& response = static_cast<const events::ClientWriteResponseEvent&>(event);
                const auto* reason = std::get_if<events::ClientWriteFailure>(&response.result);
                if (response.client_node == events::default_client_node && reason && (*reason == events::ClientWriteFailure::leader_unknown || *reason == events::ClientWriteFailure::stale_redirect) && !response.retry_command.empty())
                {
                        deferred_writes_.push_back({response.request_id, response.retry_command});
                }
                return true;
        }

        bool Simulator::handle_workload_write(const scheduler::Event& event)
        {
                const auto* write = dynamic_cast<const events::WorkloadWriteEvent*>(&event);
                if (!write || !write->scheduler || !write->nodes || !write->network_name || write->nodes->empty() || write->command.empty())
                {
                        return false;
                }
                if (write->target != events::WorkloadTarget::current_leader)
                {
                        return events::handle_workload_write(event);
                }
                if (deferred_writes_.empty() && std::ranges::any_of(nodes_, [](const NodeState& node)
                {
                        return node.role() == NodeRole::leader;
                }))
                {
                        return events::handle_workload_write(event);
                }
                deferred_writes_.push_back({write->request_id, write->command});
                return true;
        }

        bool Simulator::retry_deferred_writes(NodeId leader_id, std::uint64_t term)
        {
                const auto& leader = nodes_[static_cast<std::size_t>(leader_id)];
                if (leader.role() != NodeRole::leader || leader.current_term() != term)
                {
                        return true;
                }

                while (!deferred_writes_.empty())
                {
                        const auto& write = deferred_writes_.front();
                        if (!events::send_client_write(scheduler_, nodes_, network_name_, election_timeout_min_, election_timeout_max_, seed_, leader_id, write.request_id, write.command, events::default_client_node, term))
                        {
                                return false;
                        }
                        deferred_writes_.pop_front();
                }
                return true;
        }

        bool Simulator::handle_stop(const scheduler::Event& event) const noexcept
        {
                return event.id == scheduler::EventId::stop && dynamic_cast<const StopEvent*>(&event) != nullptr;
        }
}
