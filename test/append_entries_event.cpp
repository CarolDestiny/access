#include "append_entries_event.hpp"

#include "config.hpp"
#include "election_timeout_event.hpp"

#include <exception>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <system_error>
#include <vector>

namespace {
        using raftsim::NodeRole;
        using raftsim::NodeState;
        using raftsim::scheduler::Event;
        using raftsim::scheduler::Scheduler;
        using raftsim::scheduler::SimTime;

        void check(bool passed, const char* message)
        {
                if (!passed)
                {
                        throw std::runtime_error(message);
                }
        }

        class ConfigFixture {
        public:
                ConfigFixture()
                {
                        const auto root = std::filesystem::temp_directory_path();
                        std::random_device random;
                        for (int attempt = 0; attempt < 16; ++attempt)
                        {
                                std::ostringstream name;
                                name << "raftsim-append-entries-test-" << std::hex << random() << random();
                                path_ = root / name.str();
                                if (std::filesystem::create_directory(path_))
                                {
                                        break;
                                }
                        }
                        if (path_.empty())
                        {
                                throw std::runtime_error("could not create test configuration directory");
                        }

                        const auto file = path_ / "config.json";
                        std::ofstream output{file, std::ios::binary};
                        output.exceptions(std::ios::failbit | std::ios::badbit);
                        output << R"json({
    "cluster": {"nodes": 5, "seed": 7, "election_timeout_ms": [10, 11], "heartbeat_interval_ms": 5},
    "networks": {"uniform": {"delay_ms": 1, "jitter_ms": 0}},
    "scenarios": {"test": {"network": "uniform", "workload": {"writes": 1, "interval_ms": 1}, "max_time_ms": 100, "faults": []}}
})json";
                        output.close();
                        check(raftsim::config::onload({.path = file.string()}), "load event test configuration");
                }

                ConfigFixture(const ConfigFixture&) = delete;
                ConfigFixture& operator=(const ConfigFixture&) = delete;

                ~ConfigFixture()
                {
                        const auto unloaded = raftsim::config::unload();
                        (void)unloaded;
                        std::error_code error;
                        std::filesystem::remove_all(path_, error);
                }

        private:
                std::filesystem::path path_;
        };

        void check_heartbeat_sends_one_request_per_follower()
        {
                Scheduler scheduler;
                std::vector<NodeState> nodes(4);
                const std::string network_name{"uniform"};
                nodes[2].set_role(NodeRole::leader);
                nodes[2].set_current_term(8);
                check(raftsim::events::send_heartbeat_timeout(scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, SimTime{5}, 2, 8), "schedule immediate leader heartbeat");

                std::unique_ptr<Event> event;
                check(scheduler.pop_next(event) && event->id == raftsim::scheduler::EventId::heartbeat_timeout, "pop heartbeat timeout");
                check(raftsim::events::handle_heartbeat_timeout(*event), "handle heartbeat timeout");

                std::vector<raftsim::NodeId> targets;
                bool next_timeout_found = false;
                while (scheduler.pop_next(event))
                {
                        if (event->id == raftsim::scheduler::EventId::append_entries_request)
                        {
                                const auto* request = dynamic_cast<const raftsim::events::AppendEntriesRequestEvent*>(event.get());
                                check(request && request->leader_id == 2, "heartbeat request identifies the leader");
                                targets.push_back(request->follower_id);
                        }
                        else if (event->id == raftsim::scheduler::EventId::heartbeat_timeout)
                        {
                                const auto* next = dynamic_cast<const raftsim::events::HeartbeatTimeoutEvent*>(event.get());
                                check(next && next->at == SimTime{5} && next->term == 8, "next heartbeat follows configured interval");
                                next_timeout_found = true;
                        }
                }
                check(targets == std::vector<raftsim::NodeId>{0, 1, 3}, "heartbeat creates one request for each other follower");
                check(next_timeout_found, "heartbeat timeout is rescheduled");
        }

        void check_append_entries_replication()
        {
                Scheduler scheduler;
                std::vector<NodeState> nodes(5);
                const std::string network_name{"uniform"};
                nodes[0].set_role(NodeRole::leader);
                nodes[0].set_current_term(3);
                nodes[0].initialize_replication_progress(nodes.size());
                check(nodes[0].append_log_entry({.term = 2, .command = "old"}), "append leader prefix");
                check(nodes[1].append_log_entry({.term = 2, .command = "old"}), "seed follower matching prefix");
                check(nodes[0].append_log_entry({.term = 3, .command = "new"}), "append leader entry");
                check(nodes[2].append_log_entry({.term = 2, .command = "old"}), "seed second follower matching prefix");

                check(raftsim::events::send_append_entries(scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, 0, 1, 3, 1, 2, {{.term = 3, .command = "new"}}, 0), "send one replication request");
                std::unique_ptr<Event> event;
                check(scheduler.pop_next(event) && event->id == raftsim::scheduler::EventId::append_entries_request, "pop replication request");
                const auto* request = dynamic_cast<const raftsim::events::AppendEntriesRequestEvent*>(event.get());
                check(request && request->previous_index == 1 && request->previous_term == 2 && request->entries.size() == 1, "request contains its previous entry and payload");
                check(raftsim::events::handle_append_entries(*event), "handle replication request");
                check(nodes[1].log().size() == 2 && nodes[1].log()[0].command == "old" && nodes[1].log()[1].command == "new", "follower appends replicated entry after matching prefix");
                check(nodes[2].log().size() == 1 && nodes[2].log()[0].command == "old", "other follower remains unchanged by this request");

                check(scheduler.pop_next(event) && event->id == raftsim::scheduler::EventId::append_entries_response, "pop replication response");
                const auto* response = dynamic_cast<const raftsim::events::AppendEntriesResponseEvent*>(event.get());
                check(response && response->success && response->match_index == 2, "response reports matched log index");
                check(raftsim::events::handle_append_entries(*event), "handle replication response");
                check(nodes[0].match_index()[1] == 2 && nodes[0].commit_index() == 0, "one follower alone does not make a five-node majority");

                check(raftsim::events::send_append_entries(scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, 0, 2, 3, 1, 2, {{.term = 3, .command = "new"}}, 0), "send second follower replication request");
                check(scheduler.pop_next(event) && raftsim::events::handle_append_entries(*event), "handle second follower request");
                check(scheduler.pop_next(event) && raftsim::events::handle_append_entries(*event), "handle second follower response");
                check(nodes[0].commit_index() == 2, "leader commits current-term entries after majority replication");
                check(nodes[1].commit_index() == 0 && nodes[2].commit_index() == 0, "commit update reaches followers on a later AppendEntries");
        }

        void check_conflict_backtracking_repairs_uncommitted_suffix()
        {
                Scheduler scheduler;
                std::vector<NodeState> nodes(3);
                const std::string network_name{"uniform"};
                auto& leader = nodes[0];
                auto& follower = nodes[1];
                leader.set_role(NodeRole::leader);
                leader.set_current_term(4);
                check(leader.append_log_entry({.term = 1, .command = "committed"}), "seed leader committed prefix");
                check(leader.append_log_entry({.term = 4, .command = "leader-b"}), "seed leader suffix entry");
                check(leader.append_log_entry({.term = 4, .command = "leader-c"}), "seed leader final entry");
                check(leader.set_commit_index(1), "mark leader common prefix committed");
                leader.initialize_replication_progress(nodes.size());

                follower.set_current_term(4);
                check(follower.append_log_entry({.term = 1, .command = "committed"}), "seed follower committed prefix");
                check(follower.append_log_entry({.term = 2, .command = "old-b"}), "seed follower conflicting suffix");
                check(follower.append_log_entry({.term = 3, .command = "old-c"}), "seed follower divergent tail");
                check(follower.set_commit_index(1), "protect follower committed prefix");

                auto schedule_from_next_index = [&]() {
                        const auto next_index = leader.next_index()[1];
                        const auto previous_index = next_index - 1;
                        std::uint64_t previous_term{};
                        check(leader.log_term(previous_index, previous_term), "read leader previous term");
                        std::vector<NodeState::LogEntry> entries;
                        if (next_index <= leader.log().size())
                        {
                                entries.assign(leader.log().begin() + static_cast<std::ptrdiff_t>(next_index - 1), leader.log().end());
                        }
                        check(raftsim::events::send_append_entries(scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, 0, 1, 4, previous_index, previous_term, std::move(entries), leader.commit_index()), "send request at follower next index");
                };

                schedule_from_next_index();
                for (int attempt = 0; attempt < 3; ++attempt)
                {
                        std::unique_ptr<Event> event;
                        do
                        {
                                check(scheduler.pop_next(event), "pop next replication request");
                        }
                        while (event->id != raftsim::scheduler::EventId::append_entries_request);
                        check(raftsim::events::handle_append_entries(*event), "handle replication attempt");

                        do
                        {
                                check(scheduler.pop_next(event), "pop replication response");
                        }
                        while (event->id != raftsim::scheduler::EventId::append_entries_response);
                        const auto* response = dynamic_cast<const raftsim::events::AppendEntriesResponseEvent*>(event.get());
                        check(response, "response has AppendEntries response type");
                        if (attempt < 2)
                        {
                                check(!response->success, "divergent prefix is rejected before backtracking reaches common prefix");
                                check(raftsim::events::handle_append_entries(*event), "handle failed response and schedule retry");
                                check(leader.next_index()[1] == static_cast<std::uint64_t>(3 - attempt), "failed response backs next index up by one");
                        }
                        else
                        {
                                check(response->success && response->match_index == 3, "request succeeds after reaching common prefix");
                                check(raftsim::events::handle_append_entries(*event), "handle successful response");
                        }
                        if (attempt < 2)
                        {
                                schedule_from_next_index();
                        }
                }

                check(follower.log().size() == 3, "follower removes divergent uncommitted suffix");
                check(follower.log()[0].command == "committed" && follower.log()[1].command == "leader-b" && follower.log()[2].command == "leader-c", "follower log now matches leader");
                check(follower.commit_index() == 1, "conflict repair preserves committed prefix");
                check(leader.match_index()[1] == 3 && leader.next_index()[1] == 4, "leader records the repaired follower log");
                check(leader.commit_index() == 3, "leader commits current-term suffix after majority replication");
        }

        void check_commit_stops_at_matched_prefix()
        {
                using namespace raftsim::events;
                Scheduler scheduler;
                std::vector<NodeState> nodes(2);
                const std::string network_name{"uniform"};
                auto& follower = nodes[1];
                check(follower.append_log_entry({.term = 1, .command = "common"}) &&
                        follower.append_log_entry({.term = 2, .command = "conflict"}), "seed follower's conflicting suffix");

                const AppendEntriesRequestEvent heartbeat{SimTime{0}, 3, 0, 1, scheduler, nodes,
                        network_name, SimTime{10}, SimTime{11}, 7, 1, 1, {}, 2};
                check(handle_append_entries(heartbeat) && follower.commit_index() == 1 &&
                        follower.log().size() == 2 && follower.log()[1].command == "conflict",
                        "heartbeat commits only the confirmed prefix and leaves the conflicting tail uncommitted");

                const AppendEntriesRequestEvent repair{SimTime{0}, 3, 0, 1, scheduler, nodes,
                        network_name, SimTime{10}, SimTime{11}, 7, 1, 1, {{.term = 3, .command = "replacement"}}, 2};
                check(handle_append_entries(repair) && follower.commit_index() == 2 &&
                        follower.log()[1].command == "replacement", "later replication replaces and commits the second entry");
        }

        void check_prefix_conflict_rejection()
        {
                Scheduler scheduler;
                std::vector<NodeState> nodes(2);
                const std::string network_name{"uniform"};
                nodes[0].set_role(NodeRole::leader);
                nodes[0].set_current_term(4);
                check(nodes[0].append_log_entry({.term = 3, .command = "leader"}), "seed leader prefix");
                nodes[1].set_current_term(4);
                check(nodes[1].append_log_entry({.term = 2, .command = "different"}), "seed follower conflicting entry");
                raftsim::events::AppendEntriesRequestEvent request{SimTime{1}, 4, 0, 1, scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, 1, 3, {}, 0};
                check(raftsim::events::handle_append_entries(request), "process conflicting request");
                std::unique_ptr<Event> event;
                check(scheduler.pop_next(event), "pop conflict response");
                const auto* response = dynamic_cast<const raftsim::events::AppendEntriesResponseEvent*>(event.get());
                check(response && !response->success, "follower rejects a mismatched prefix");
        }

        void check_timeout_after_higher_term_response()
        {
                using namespace raftsim::events;
                Scheduler scheduler;
                std::vector<NodeState> nodes(5);
                const std::string network_name{"uniform"};
                auto& leader = nodes[0];
                leader.set_role(NodeRole::leader);
                leader.set_current_term(1);
                leader.increment_election_timer_generation();
                const AppendEntriesResponseEvent response{SimTime{0}, 2, 0, 1, false, 0, scheduler, nodes,
                        network_name, SimTime{10}, SimTime{10}, 7};
                check(handle_append_entries(response) && leader.role() == NodeRole::follower && leader.current_term() == 2,
                        "higher-term append response demotes leader");
                std::unique_ptr<Event> event;
                check(scheduler.pop_next(event) && event->at == SimTime{10} && handle_election_timeout(*event) &&
                        leader.role() == NodeRole::candidate && leader.current_term() == 3,
                        "former leader starts an election after the new timeout");
        }
}

int main()
{
        try
        {
                ConfigFixture config;
                check_heartbeat_sends_one_request_per_follower();
                check_append_entries_replication();
                check_conflict_backtracking_repairs_uncommitted_suffix();
                check_commit_stops_at_matched_prefix();
                check_prefix_conflict_rejection();
                check_timeout_after_higher_term_response();
                return 0;
        }
        catch (const std::exception& error)
        {
                std::cerr << "AppendEntries event test failed: " << error.what() << '\n';
                return 1;
        }
}
