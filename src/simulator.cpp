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
#include <iterator>
#include <memory>
#include <numeric>

namespace raftsim {
        class Simulator::StopEvent final : public scheduler::Event {
        public:
                explicit StopEvent(scheduler::SimTime at) noexcept : Event{scheduler::EventId::stop, at}
                {
                }
        };

        class Simulator::LeaderCrashEvent final : public scheduler::Event {
        public:
                explicit LeaderCrashEvent(scheduler::SimTime at) noexcept : Event{scheduler::EventId::leader_crash, at}
                {
                }
        };

        class Simulator::NodeCrashEvent final : public scheduler::Event {
        public:
                NodeCrashEvent(scheduler::SimTime at, NodeId node) noexcept : Event{scheduler::EventId::node_crash, at}, target{node}
                {
                }

                const NodeId target;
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
                scheduler_ = scheduler::Scheduler{seed_};
                scheduler_.set_observer(event_observer_);
                if (event_observer_)
                {
                        scheduler_.note("scenario=" + scenario_name_ + " network=" + network_name_ +
                                " seed=" + std::to_string(seed_) + " max_time=" + std::to_string(max_time_.count()) + "ms");
                }
                nodes_.assign(static_cast<std::size_t>(node_count), NodeState{});
                live_nodes_.resize(nodes_.size());
                std::iota(live_nodes_.begin(), live_nodes_.end(), NodeId{0});
                client_node_ = events::default_client_node;
                expected_commands_.clear();
                deferred_writes_.clear();
                if (!init_faults())
                {
                        return false;
                }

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

        bool Simulator::init_faults()
        {
                commit_triggered_crashes_.clear();
                partitions_.clear();
                first_leader_crash_.reset();
                std::size_t fault_count{};
                if (!config::get_fault_count(scenario_name_, fault_count))
                {
                        return false;
                }
                for (std::size_t index = 0; index < fault_count; ++index)
                {
                        config::FaultType type{};
                        if (!config::get_fault_type(scenario_name_, index, type))
                        {
                                return false;
                        }
                        if (type == config::FaultType::partition)
                        {
                                if (!init_partition(index))
                                {
                                        return false;
                                }
                                continue;
                        }
                        std::optional<NodeId> target;
                        if (type == config::FaultType::crash_node)
                        {
                                NodeId id{};
                                if (!config::get_fault_node(scenario_name_, index, id))
                                {
                                        return false;
                                }
                                target = id;
                        }
                        else if (type != config::FaultType::crash_leader)
                        {
                                return false;
                        }

                        std::uint64_t threshold{};
                        if (config::get_fault_after_committed_writes(scenario_name_, index, threshold))
                        {
                                commit_triggered_crashes_.push_back({threshold, target});
                                continue;
                        }
                        scheduler::SimTime at{};
                        if (!config::get_fault_at(scenario_name_, index, at))
                        {
                                return false;
                        }
                        scheduler::EventPtr crash;
                        if (target)
                        {
                                crash = std::make_unique<NodeCrashEvent>(at, *target);
                        }
                        else
                        {
                                crash = std::make_unique<LeaderCrashEvent>(at);
                        }
                        if (!scheduler_.schedule(std::move(crash)))
                        {
                                return false;
                        }
                }
                return true;
        }

        bool Simulator::init_partition(std::size_t index)
        {
                Partition partition{};
                std::span<const NodeId> first_group;
                std::span<const NodeId> second_group;
                if (!config::get_fault_groups(scenario_name_, index, first_group, second_group) ||
                        !config::get_fault_duration(scenario_name_, index, partition.duration))
                {
                        return false;
                }
                scheduler::SimTime at{};
                if (config::get_fault_at(scenario_name_, index, at))
                {
                        partition.start = at;
                }
                else if (!config::get_fault_after_committed_writes(scenario_name_, index, partition.after_committed_writes))
                {
                        return false;
                }
                partition.second_group.resize(nodes_.size());
                for (const auto node : second_group)
                {
                        partition.second_group[static_cast<std::size_t>(node)] = true;
                }
                if (event_observer_ && partition.start)
                {
                        scheduler_.note("configured partition start=" + std::to_string(partition.start->count()) +
                                "ms duration=" + std::to_string(partition.duration.count()) + "ms");
                }
                partitions_.push_back(std::move(partition));
                return true;
        }

        void Simulator::activate_commit_triggered_partitions()
        {
                for (auto& partition : partitions_)
                {
                        if (partition.start)
                        {
                                continue;
                        }
                        const auto reached_threshold = std::ranges::any_of(live_nodes_, [this, &partition](NodeId id)
                        {
                                const auto& node = nodes_[static_cast<std::size_t>(id)];
                                return node.role() == NodeRole::leader && node.commit_index() >= partition.after_committed_writes;
                        });
                        if (reached_threshold)
                        {
                                partition.start = scheduler_.now();
                                if (event_observer_)
                                {
                                        scheduler_.note("partition activated at " + std::to_string(scheduler_.now().count()) + "ms after committed index " + std::to_string(partition.after_committed_writes));
                                }
                        }
                }
        }

        bool Simulator::is_valid_node(NodeId node) const noexcept
        {
                return node >= 0 && static_cast<std::size_t>(node) < nodes_.size();
        }

        bool Simulator::is_partitioned(NodeId from, NodeId to) const noexcept
        {
                if (from == to)
                {
                        return false;
                }
                const auto now = scheduler_.now();
                return std::ranges::any_of(partitions_, [from, to, now](const Partition& partition)
                {
                        return partition.start && now >= *partition.start && now - *partition.start < partition.duration &&
                                partition.second_group[static_cast<std::size_t>(from)] != partition.second_group[static_cast<std::size_t>(to)];
                });
        }

        bool Simulator::is_live(NodeId node) const noexcept
        {
                return std::ranges::find(live_nodes_, node) != live_nodes_.end();
        }

        bool Simulator::find_live_leader(NodeId& out) const noexcept
        {
                const auto leader = std::ranges::find_if(live_nodes_, [this](NodeId node)
                {
                        return nodes_[static_cast<std::size_t>(node)].role() == NodeRole::leader;
                });
                if (leader == live_nodes_.end())
                {
                        return false;
                }
                out = *leader;
                return true;
        }

        bool Simulator::crash_leader()
        {
                NodeId leader{};
                return find_live_leader(leader) && crash_node(leader);
        }

        bool Simulator::crash_node(NodeId id)
        {
                if (!is_valid_node(id))
                {
                        return false;
                }
                if (!is_live(id))
                {
                        if (event_observer_)
                        {
                                scheduler_.note("skipped crash: node " + std::to_string(id) + " already crashed");
                        }
                        return true;
                }
                const auto& node = nodes_[static_cast<std::size_t>(id)];
                const bool leader = node.role() == NodeRole::leader;
                if (!event_observer_)
                {
                        std::cerr << '[' << scheduler_.now().count() << " ms] " << (leader ? "Leader " : "Node ") << id
                                  << " crashed in term " << node.current_term() << " at commit index " << node.commit_index() << '\n';
                }
                else
                {
                        scheduler_.note(std::string{leader ? "leader " : "node "} + std::to_string(id) +
                        " crashed in term " + std::to_string(node.current_term()) +
                                " at commit index " + std::to_string(node.commit_index()));
                }
                if (leader && !first_leader_crash_)
                {
                        first_leader_crash_ = LeaderCrash{scheduler_.now(), node.current_term()};
                }
                nodes_[id].set_pending_ack(std::nullopt);
                std::erase(live_nodes_, id);
                if (client_node_ == id && !live_nodes_.empty())
                {
                        client_node_ = live_nodes_.front();
                        if (event_observer_)
                        {
                                scheduler_.note("client reattached to node " + std::to_string(client_node_));
                        }
                }
                return true;
        }

        bool Simulator::check_commit_triggered_crash()
        {
                NodeId leader{};
                if (commit_triggered_crashes_.empty() || !find_live_leader(leader))
                {
                        return true;
                }
                const auto committed = nodes_[static_cast<std::size_t>(leader)].commit_index();
                for (auto trigger = commit_triggered_crashes_.begin(); trigger != commit_triggered_crashes_.end();)
                {
                        if (committed < trigger->threshold)
                        {
                                ++trigger;
                                continue;
                        }
                        if (!crash_node(trigger->target.value_or(leader)))
                        {
                                return false;
                        }
                        trigger = commit_triggered_crashes_.erase(trigger);
                }
                return true;
        }

        void Simulator::set_event_observer(scheduler::ScheduleObserver* observer) noexcept
        {
                event_observer_ = observer;
        }

        void Simulator::configure_ack_delay(std::chrono::milliseconds limit, AckMode mode) noexcept
        {
                for (auto& node : nodes_)
                {
                        node.configure_ack_delay(limit, mode);
                }
        }

        void Simulator::limit_node_events(unsigned limit, unsigned boosted_limit)
        {
                scheduler_.limit_nodes(nodes_.size(), limit, [](const scheduler::Event& event) -> int
                {
                        const auto recipient = [&event]<typename Message>(const NodeId Message::* member)
                        {
                                const auto* message = dynamic_cast<const Message*>(&event);
                                return message ? message->*member : NodeId{-1};
                        };
                        switch (event.id)
                        {
                                case scheduler::EventId::election_timeout: return recipient(&events::ElectionTimeoutEvent::node);
                                case scheduler::EventId::request_vote_request: return recipient(&events::RequestVoteRequestEvent::target_id);
                                case scheduler::EventId::request_vote_response: return recipient(&events::RequestVoteResponseEvent::candidate_id);
                                case scheduler::EventId::append_entries_request: return recipient(&events::AppendEntriesRequestEvent::follower_id);
                                case scheduler::EventId::append_entries_response: return recipient(&events::AppendEntriesResponseEvent::leader_id);
                                case scheduler::EventId::ack_timeout: return recipient(&events::AckTimeoutEvent::follower_id);
                                case scheduler::EventId::heartbeat_timeout: return recipient(&events::HeartbeatTimeoutEvent::leader_id);
                                case scheduler::EventId::client_write: return recipient(&events::ClientWriteEvent::target_id);
                                default: return -1;
                        }
                }, [this]
                {
                        NodeId leader{};
                        return find_live_leader(leader) ? leader : NodeId{-1};
                }, boosted_limit);
        }

        bool Simulator::exec(RaftValidationResult& out)
        {
                SimulationResult result;
                if (!exec(result))
                {
                        return false;
                }
                out = result.validation;
                return true;
        }

        bool Simulator::exec(SimulationResult& out)
        {
                if (!initialized_)
                {
                        return false;
                }
                initialized_ = false;
                scheduler_.set_observer(event_observer_);
                RaftValidator validator;
                SimulationResult result;
                const auto finish = [this](std::string_view outcome)
                {
                        if (event_observer_)
                        {
                                event_observer_->finish(outcome);
                        }
                };
                const auto end_event = [this](const scheduler::Event& event, bool success, bool stopped)
                {
                        if (event_observer_)
                        {
                                event_observer_->end_event(event, success, stopped, nodes_);
                        }
                };
                std::uint64_t handled{};

                scheduler::EventPtr event;
                while (scheduler_.pop_next(event))
                {
                        if (event_observer_)
                        {
                                event_observer_->begin_event(*event, ++handled, nodes_);
                        }
                        bool stop{};
                        if (!dispatch(*event, stop) || !validator.observe(nodes_))
                        {
                                end_event(*event, false, false);
                                finish("failed");
                                return false;
                        }
                        if (stop)
                        {
                                if (!validator.validate(nodes_, live_nodes_, expected_commands_, result.validation))
                                {
                                        end_event(*event, false, true);
                                        finish("validation_failed");
                                        return false;
                                }
                                const auto now = scheduler_.now();
                                result.logs_consistent_after_heal = !partitions_.empty() &&
                                        std::ranges::all_of(partitions_, [now](const Partition& partition)
                                        {
                                                return partition.start && now >= *partition.start &&
                                                        now - *partition.start >= partition.duration;
                                        }) && result.validation.live_committed_logs_consistent;
                                out = result;
                                if (event_observer_)
                                {
                                        event_observer_->note("validation: election_safety=" + std::string{result.validation.election_safety_passed ? "passed" : "failed"} +
                                                " committed_log_consistency=" + (result.validation.committed_log_consistency_passed ? "passed" : "failed") +
                                                " majority_replication=" + (result.validation.majority_replication_passed ? "passed" : "failed") +
                                                " expected_writes=" + (result.validation.expected_writes_passed ? "passed" : "failed") +
                                                " committed_entries=" + std::to_string(result.validation.committed_entries));
                                }
                                end_event(*event, true, true);
                                finish("completed");
                                return true;
                        }
                        if (first_leader_crash_ && !result.reelection_time &&
                                std::ranges::any_of(live_nodes_, [this](NodeId id)
                                {
                                        const auto& node = nodes_[static_cast<std::size_t>(id)];
                                        return node.role() == NodeRole::leader && node.current_term() > first_leader_crash_->term;
                                }))
                        {
                                result.reelection_time = scheduler_.now() - first_leader_crash_->at;
                        }
                        activate_commit_triggered_partitions();
                        const bool success = check_commit_triggered_crash();
                        end_event(*event, success, false);
                        if (!success)
                        {
                                finish("failed");
                                return false;
                        }
                }

                finish("queue_exhausted");
                std::cerr << "Event queue became empty before the stop event\n";
                return false;
        }

        bool Simulator::dispatch(const scheduler::Event& event, bool& stop_out)
        {
                stop_out = false;
                const auto deliver = [this, &event]<typename Message>(const NodeId Message::* recipient, auto handler,
                        const NodeId Message::* sender = nullptr)
                {
                        const auto* message = dynamic_cast<const Message*>(&event);
                        if (!message)
                        {
                                return false;
                        }
                        const auto node = message->*recipient;
                        if (!is_valid_node(node) || (sender && !is_valid_node(message->*sender)))
                        {
                                return false;
                        }
                        if (!is_live(node))
                        {
                                if (event_observer_)
                                {
                                        scheduler_.note("dropped: recipient node " + std::to_string(node) + " is crashed");
                                }
                                return true;
                        }
                        if (sender && is_partitioned(message->*sender, node))
                        {
                                if (event_observer_)
                                {
                                        scheduler_.note("dropped: link " + std::to_string(message->*sender) + "->" + std::to_string(node) + " is partitioned");
                                }
                                return true;
                        }
                        if (event.id == scheduler::EventId::append_entries_response)
                        {
                                nodes_[node].observe_queue(scheduler_.now(), event.at);
                        }
                        return handler(event);
                };
                switch (event.id)
                {
                        case scheduler::EventId::stop:
                                stop_out = handle_stop(event);
                                return stop_out;
                        case scheduler::EventId::leader_crash:
                        {
                                NodeId leader{};
                                if (!dynamic_cast<const LeaderCrashEvent*>(&event))
                                {
                                        return false;
                                }
                                if (!find_live_leader(leader))
                                {
                                        scheduler_.note("skipped crash: no live Leader");
                                        return true;
                                }
                                return crash_leader();
                        }
                        case scheduler::EventId::node_crash:
                        {
                                const auto* crash = dynamic_cast<const NodeCrashEvent*>(&event);
                                return crash && crash_node(crash->target);
                        }
                        case scheduler::EventId::election_timeout:
                                return deliver(&events::ElectionTimeoutEvent::node, events::handle_election_timeout);
                        case scheduler::EventId::request_vote_request:
                                return deliver(&events::RequestVoteRequestEvent::target_id, events::handle_request_vote,
                                        &events::RequestVoteRequestEvent::candidate_id);
                        case scheduler::EventId::request_vote_response:
                                return deliver(&events::RequestVoteResponseEvent::candidate_id, events::handle_request_vote,
                                        &events::RequestVoteResponseEvent::voter_id);
                        case scheduler::EventId::append_entries_request:
                                return deliver(&events::AppendEntriesRequestEvent::follower_id,
                                        [this](const auto& request) { return handle_append_entries_request(request); },
                                        &events::AppendEntriesRequestEvent::leader_id);
                        case scheduler::EventId::append_entries_response:
                                return deliver(&events::AppendEntriesResponseEvent::leader_id, events::handle_append_entries,
                                        &events::AppendEntriesResponseEvent::follower_id);
                        case scheduler::EventId::ack_timeout:
                                return deliver(&events::AckTimeoutEvent::follower_id, events::handle_append_entries);
                        case scheduler::EventId::heartbeat_timeout:
                                return deliver(&events::HeartbeatTimeoutEvent::leader_id,
                                        [this](const auto& timeout) { return handle_heartbeat_timeout(timeout); });
                        case scheduler::EventId::client_write:
                        {
                                const auto* write = dynamic_cast<const events::ClientWriteEvent*>(&event);
                                if (!write || !is_valid_node(write->target_id) || !is_valid_node(write->client_node))
                                {
                                        return false;
                                }
                                const bool target_crashed = !is_live(write->target_id);
                                if (target_crashed || is_partitioned(write->client_node, write->target_id))
                                {
                                        // The request never reached the server, so it is safe to retry.
                                        deferred_writes_.push_back({write->request_id, write->command});
                                        scheduler_.note(target_crashed ? "queued: recipient crashed before delivery" : "queued: client link partitioned before delivery");
                                        return true;
                                }
                                nodes_[write->target_id].observe_queue(scheduler_.now(), event.at);
                                return events::handle_client_write(event);
                        }
                        case scheduler::EventId::client_write_response:
                                return deliver(&events::ClientWriteResponseEvent::client_node,
                                        [this](const auto& response) { return handle_client_write_response(response); },
                                        &events::ClientWriteResponseEvent::server_id);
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
                if (deferred_writes_.empty() || request.follower_id != client_node_)
                {
                        return true;
                }
                const auto& client_node = nodes_[static_cast<std::size_t>(client_node_)];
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
                if (deferred_writes_.empty() || heartbeat.leader_id != client_node_)
                {
                        return true;
                }
                return retry_deferred_writes(heartbeat.leader_id, heartbeat.term);
        }

        bool Simulator::handle_client_write_response(const scheduler::Event& event)
        {
                const auto& response = static_cast<const events::ClientWriteResponseEvent&>(event);
                const auto* redirect = std::get_if<events::ClientWriteRedirect>(&response.result);
                if (redirect && is_valid_node(redirect->leader_id) && redirect->leader_id != response.server_id &&
                        response.client_node == client_node_ &&
                        (!is_live(redirect->leader_id) || is_partitioned(response.client_node, redirect->leader_id)))
                {
                        if (redirect->command.empty())
                        {
                                return false;
                        }
                        deferred_writes_.push_back({response.request_id, redirect->command});
                        scheduler_.note("queued: redirected Leader is unreachable");
                        return true;
                }
                if (!events::handle_client_write_response(event))
                {
                        return false;
                }

                const auto* reason = std::get_if<events::ClientWriteFailure>(&response.result);
                if (response.client_node == client_node_ && reason && (*reason == events::ClientWriteFailure::leader_unknown || *reason == events::ClientWriteFailure::stale_redirect) && !response.retry_command.empty())
                {
                        deferred_writes_.push_back({response.request_id, response.retry_command});
                        scheduler_.note("queued for retry after client response");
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
                if (live_nodes_.empty())
                {
                        scheduler_.note("workload request dropped: no live nodes");
                        return true;
                }
                if (write->target != events::WorkloadTarget::current_leader)
                {
                        return events::handle_workload_write(event, live_nodes_, client_node_);
                }
                if (deferred_writes_.empty())
                {
                        std::vector<NodeId> reachable_nodes;
                        std::ranges::copy_if(live_nodes_, std::back_inserter(reachable_nodes), [this](NodeId node)
                        {
                                return !is_partitioned(client_node_, node);
                        });
                        if (std::ranges::any_of(reachable_nodes, [this](NodeId node)
                        {
                                return nodes_[static_cast<std::size_t>(node)].role() == NodeRole::leader;
                        }))
                        {
                                return events::handle_workload_write(event, reachable_nodes, client_node_);
                        }
                }
                deferred_writes_.push_back({write->request_id, write->command});
                if (event_observer_)
                {
                        scheduler_.note("request " + std::to_string(write->request_id) + " appended to deferred FIFO; queued=" + std::to_string(deferred_writes_.size()));
                }
                return true;
        }

        bool Simulator::retry_deferred_writes(NodeId leader_id, std::uint64_t term)
        {
                const auto& leader = nodes_[static_cast<std::size_t>(leader_id)];
                if (!is_live(leader_id) || is_partitioned(client_node_, leader_id) ||
                        leader.role() != NodeRole::leader || leader.current_term() != term)
                {
                        scheduler_.note("deferred writes remain queued: leader unavailable or client link partitioned");
                        return true;
                }

                while (!deferred_writes_.empty())
                {
                        const auto& write = deferred_writes_.front();
                        if (!events::send_client_write(scheduler_, nodes_, network_name_, election_timeout_min_, election_timeout_max_, seed_, leader_id, write.request_id, write.command, client_node_, term))
                        {
                                return false;
                        }
                        if (event_observer_)
                        {
                                scheduler_.note("retry deferred request " + std::to_string(write.request_id) + " to leader " + std::to_string(leader_id) + " in term " + std::to_string(term));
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
