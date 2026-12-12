#include "event_log.hpp"

#include "append_entries_event.hpp"
#include "client_write_event.hpp"
#include "election_timeout_event.hpp"
#include "latency_probe.hpp"
#include "request_vote_event.hpp"
#include "workload_write_event.hpp"

#include <iomanip>
#include <ostream>
#include <sstream>
#include <variant>

namespace raftsim {
        namespace {
                [[nodiscard]] const char* role_name(NodeRole role) noexcept
                {
                        switch (role)
                        {
                                case NodeRole::follower:
                                        return "Follower";
                                case NodeRole::candidate:
                                        return "Candidate";
                                case NodeRole::leader:
                                        return "Leader";
                        }
                        return "Unknown";
                }

                [[nodiscard]] const char* failure_name(events::ClientWriteFailure failure) noexcept
                {
                        switch (failure)
                        {
                                case events::ClientWriteFailure::leader_unknown:
                                        return "leader_unknown";
                                case events::ClientWriteFailure::stale_redirect:
                                        return "stale_redirect";
                                case events::ClientWriteFailure::leadership_lost:
                                        return "leadership_lost";
                        }
                        return "unknown";
                }

                [[nodiscard]] const char* result_name(const events::ClientWriteResult& result) noexcept
                {
                        if (std::holds_alternative<events::ClientWriteSuccess>(result))
                        {
                                return "success";
                        }
                        if (std::holds_alternative<events::ClientWriteRedirect>(result))
                        {
                                return "redirect";
                        }
                        return failure_name(std::get<events::ClientWriteFailure>(result));
                }
        }

        EventLog::EventLog(std::ostream& output) : output_{output}
        {
        }

        void EventLog::print_time(scheduler::SimTime time)
        {
                if (current_time_ && *current_time_ == time)
                {
                        return;
                }
                current_time_ = time;
                output_ << '[' << std::setw(8) << std::setfill('0') << time.count() << " ms]\n";
        }

        void EventLog::scheduled(const scheduler::Event& event)
        {
                std::ostringstream line;
                line << '#' << event.sequence << ' ' << describe(event)
                     << " scheduled=" << event.at.count() << "ms enqueued=" << event.enqueued_at.count() << "ms";
                if (event.parent_sequence)
                {
                        line << " parent=#" << *event.parent_sequence;
                }
                if (event_open_)
                {
                        scheduled_during_event_.push_back(line.str());
                        return;
                }
                print_time(event.enqueued_at);
                output_ << "  enqueue " << line.str() << '\n';
        }

        void EventLog::begin_event(const scheduler::Event& event, std::uint64_t handled, std::span<const NodeState> nodes)
        {
                event_open_ = true;
                handled_ = handled;
                scheduled_during_event_.clear();
                before_.clear();
                before_.reserve(nodes.size());
                for (const auto& node : nodes)
                {
                        before_.push_back({node.role(), node.current_term(), node.commit_index(), node.log().size()});
                }
                print_time(event.at);
                output_ << "  process " << handled_ << " | event #" << event.sequence << ' '
                        << describe(event) << " (scheduled=" << event.at.count() << "ms, enqueued="
                        << event.enqueued_at.count() << "ms, queue_delay=" << (event.at - event.enqueued_at).count() << "ms";
                if (event.parent_sequence)
                {
                        output_ << ", parent=#" << *event.parent_sequence;
                }
                output_ << ")\n";
        }

        void EventLog::note(std::string_view detail)
        {
                output_ << (event_open_ ? "    " : "  ") << detail << '\n';
        }

        void EventLog::print_snapshot_changes(std::span<const NodeState> nodes)
        {
                for (std::size_t id = 0; id < nodes.size(); ++id)
                {
                        const auto& node = nodes[id];
                        const auto& before = before_[id];
                        if (before.role != node.role() || before.term != node.current_term() ||
                                before.commit_index != node.commit_index() || before.log_size != node.log().size())
                        {
                                output_ << "    state node=" << id
                                        << " role=" << role_name(before.role) << "->" << role_name(node.role())
                                        << " term=" << before.term << "->" << node.current_term()
                                        << " log_size=" << before.log_size << "->" << node.log().size()
                                        << " commit_index=" << before.commit_index << "->" << node.commit_index() << '\n';
                        }
                }
        }

        void EventLog::end_event(const scheduler::Event&, bool success, bool stopped, std::span<const NodeState> nodes)
        {
                print_snapshot_changes(nodes);
                for (const auto& scheduled : scheduled_during_event_)
                {
                        output_ << "    enqueue " << scheduled << '\n';
                }
                output_ << "    result=" << (success ? (stopped ? "simulation_stopped" : "processed") : "processing_failed") << '\n';
                event_open_ = false;
        }

        void EventLog::finish(std::string_view outcome)
        {
                output_ << "\nSimulation " << outcome << "; processed_events=" << handled_ << '\n';
                current_time_.reset();
        }

        std::string EventLog::describe(const scheduler::Event& event) const
        {
                std::ostringstream description;
                if (const auto* value = dynamic_cast<const events::ElectionTimeoutEvent*>(&event))
                {
                        description << "ElectionTimeout node=" << value->node << " generation=" << value->generation;
                }
                else if (const auto* value = dynamic_cast<const events::LatencyProbeEvent*>(&event))
                {
                        using scheduler::EventId;
                        if (event.id == EventId::latency_probe_tick)
                        {
                                description << "LatencyProbeTick";
                        }
                        else if (event.id == EventId::latency_probe_deadline)
                        {
                                description << "LatencyProbeDeadline node=" << value->to
                                            << " sent_at=" << value->sent_at.count() << "ms";
                        }
                        else
                        {
                                description << (event.id == EventId::latency_probe_request ? "LatencyProbeRequest" : "LatencyProbeResponse")
                                            << " from=" << value->from << " to=" << value->to
                                            << " sent_at=" << value->sent_at.count() << "ms";
                        }
                }
                else if (const auto* value = dynamic_cast<const events::RequestVoteRequestEvent*>(&event))
                {
                        description << "RequestVoteRequest candidate=" << value->candidate_id << " target=" << value->target_id
                                    << " term=" << value->term << " candidate_log=(term=" << value->last_log_term
                                    << ",index=" << value->last_log_index << ')';
                }
                else if (const auto* value = dynamic_cast<const events::RequestVoteResponseEvent*>(&event))
                {
                        description << "RequestVoteResponse candidate=" << value->candidate_id << " voter=" << value->voter_id
                                    << " term=" << value->term << " granted=" << std::boolalpha << value->vote_granted;
                }
                else if (const auto* value = dynamic_cast<const events::AppendEntriesRequestEvent*>(&event))
                {
                        description << "AppendEntriesRequest leader=" << value->leader_id << " follower=" << value->follower_id
                                    << " term=" << value->term << " previous=(index=" << value->previous_index
                                    << ",term=" << value->previous_term << ") entries=" << value->entries.size()
                                    << " leader_commit=" << value->leader_commit;
                        if (!value->entries.empty())
                        {
                                description << " first=" << value->entries.front().command << " last=" << value->entries.back().command;
                        }
                }
                else if (const auto* value = dynamic_cast<const events::AppendEntriesResponseEvent*>(&event))
                {
                        description << "AppendEntriesResponse leader=" << value->leader_id << " follower=" << value->follower_id
                                    << " term=" << value->term << " success=" << std::boolalpha << value->success
                                    << " match_index=" << value->match_index;
                }
                else if (const auto* value = dynamic_cast<const events::HeartbeatTimeoutEvent*>(&event))
                {
                        description << "HeartbeatTimeout leader=" << value->leader_id << " term=" << value->term;
                }
                else if (const auto* value = dynamic_cast<const events::ClientWriteEvent*>(&event))
                {
                        description << "ClientWrite request=" << value->request_id << " command=" << value->command
                                    << " target=" << value->target_id << " client=" << value->client_node;
                        if (value->redirected_term)
                        {
                                description << " redirected_term=" << *value->redirected_term;
                        }
                }
                else if (const auto* value = dynamic_cast<const events::WorkloadWriteEvent*>(&event))
                {
                        description << "WorkloadWrite request=" << value->request_id << " command=" << value->command;
                }
                else if (const auto* value = dynamic_cast<const events::ClientWriteResponseEvent*>(&event))
                {
                        description << "ClientWriteResponse request=" << value->request_id << " server=" << value->server_id
                                    << " client=" << value->client_node << " result=" << result_name(value->result);
                        if (const auto* redirect = std::get_if<events::ClientWriteRedirect>(&value->result))
                        {
                                description << " leader=" << redirect->leader_id << " term=" << redirect->term;
                        }
                }
                else
                {
                        switch (event.id)
                        {
                                case scheduler::EventId::stop:
                                        description << "Stop";
                                        break;
                                case scheduler::EventId::leader_crash:
                                        description << "LeaderCrash";
                                        break;
                                case scheduler::EventId::node_crash:
                                        description << "NodeCrash";
                                        break;
                                default:
                                        description << "UnknownEvent id=" << static_cast<unsigned>(event.id);
                                        break;
                        }
                }
                return description.str();
        }
}
