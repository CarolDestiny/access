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

        void check_pressure_feedback()
        {
                NodeState leader;
                leader.set_role(NodeRole::leader);
                leader.configure_ack_delay(SimTime{20}, raftsim::AckMode::quorum);
                leader.initialize_replication_progress(5);
                for (int i = 0; i < 10; ++i)
                {
                        check(leader.append_log_entry({1, "write"}), "prepare leader log");
                }
                check(leader.set_match_index(1, 9) && leader.set_match_index(2, 5) &&
                        leader.set_match_index(3, 3) && leader.set_match_index(4, 2), "set confirmed progress");
                leader.observe_queue(SimTime{2}, SimTime{0});
                const auto cool = leader.ack_feedback(0, 1, SimTime{2});
                check(cool && !cool->busy && cool->boundary == 5 && cool->highest_other == 5 &&
                        cool->gain(10) == 0, "exclude recipient when computing the best other match");
                leader.observe_queue(SimTime{3}, SimTime{0});
                const auto hot = leader.ack_feedback(0, 2, SimTime{3});
                check(hot && hot->busy && hot->gain(10) == 4 && hot->gain(7) == 2 && hot->gain(1) == 0,
                        "only count possible increases over the quorum boundary");
                leader.configure_ack_delay(SimTime{20}, raftsim::AckMode::ranked);
                for (unsigned peer = 1; peer < 5; ++peer)
                {
                        const auto hint = leader.ack_feedback(0, peer, SimTime{4});
                        check(hint && hint->busy && hint->priority == (peer == 2), "only the runner-up fills the gap");
                }
                check(leader.ack_feedback(0, 2, SimTime{102})->stalled, "stalled progress overrides pressure");
                check(leader.set_commit_index(5), "advance commit");
                const auto recovered = leader.ack_feedback(0, 2, SimTime{103});
                check(!recovered->busy && !recovered->stalled, "pressure expires and progress resumes");
                check(leader.set_match_index(2, 9) && leader.ack_feedback(0, 3, SimTime{104})->gain(10) == 0,
                        "ties count as distinct confirmed followers");
                check(leader.set_match_index(3, 9) && leader.set_match_index(4, 9), "tie all four peers");
                for (unsigned peer = 1; peer < 5; ++peer)
                {
                        const auto hint = leader.ack_feedback(0, peer, SimTime{105});
                        check(hint && hint->priority == (peer <= 2), "break ties by ID to start exactly one pair");
                }

                NodeState follower;
                follower.set_leader_hint(0);
                check(follower.accept_feedback(*hot).busy && follower.accept_feedback(*cool).busy,
                        "older feedback cannot overwrite newer feedback");
                follower.set_current_term(2);
                check(!follower.accept_feedback(*cool).busy, "new term accepts lower feedback epoch");
        }

        void check_pressure_deadline()
        {
                using namespace raftsim::events;
                Scheduler scheduler;
                std::vector<NodeState> nodes(5);
                const std::string network{"uniform"};
                AppendEntriesRequestEvent data{SimTime{0}, 1, 0, 1, scheduler, nodes, network,
                        SimTime{100}, SimTime{110}, 7, 0, 0, {{1, "write"}}, 0};
                data.ack_delay = SimTime{20};
                data.feedback = NodeState::AckFeedback{.epoch = 1, .busy = true};
                check(handle_append_entries(data) && nodes[1].pending_ack()->deadline == SimTime{20},
                        "G3 uses full budget under pressure");
                data.feedback = NodeState::AckFeedback{.epoch = 2, .busy = true, .highest_other = 1};
                check(handle_append_entries(data) && nodes[1].pending_ack()->deadline == SimTime{10},
                        "positive G4 gain tightens the deadline");
                data.feedback = NodeState::AckFeedback{.epoch = 3, .busy = true, .stalled = true};
                check(handle_append_entries(data) && !nodes[1].pending_ack(), "stall forces immediate ACK");
                data.feedback = NodeState::AckFeedback{.epoch = 4, .busy = true, .highest_other = 1, .priority = false};
                check(handle_append_entries(data) && nodes[1].pending_ack()->deadline == SimTime{20},
                        "redundant positive gain keeps the full budget");
                data.feedback = NodeState::AckFeedback{.epoch = 5, .busy = true, .boundary = 1, .priority = true};
                check(handle_append_entries(data) && nodes[1].pending_ack()->deadline == SimTime{20},
                        "priority cannot accelerate a prefix already covered");
                data.feedback = NodeState::AckFeedback{.epoch = 6, .busy = true, .priority = true};
                check(handle_append_entries(data) && nodes[1].pending_ack()->deadline == SimTime{10},
                        "a designated peer can start a pair without individual gain");
        }

        void check_joint_ack()
        {
                NodeState leader;
                leader.set_role(NodeRole::leader);
                leader.configure_ack_delay(SimTime{20}, raftsim::AckMode::joint);
                leader.initialize_replication_progress(5);
                for (int i = 0; i < 6; ++i) check(leader.append_log_entry({1, "write"}), "joint log");
                leader.observe_queue(SimTime{3}, SimTime{0});
                const auto tied = leader.ack_feedback(0, 1, SimTime{3});
                check(tied && tied->busy && tied->utility(0) == -1 && tied->utility(1) == 1 && tied->expedite(1),
                        "one shared entry can start a pair under moderate pressure");
                check(!leader.ack_feedback(0, 3, SimTime{3})->expedite(6), "extra peer is redundant");
                leader.observe_queue(SimTime{6}, SimTime{0});
                const auto high = leader.ack_feedback(0, 2, SimTime{6});
                check(high && !high->expedite(1) && high->expedite(2), "two shared entries cover severe cost");
                check(leader.set_match_index(1, 4) && leader.set_match_index(2, 2), "joint progress");
                const auto second = leader.ack_feedback(0, 2, SimTime{7});
                check(second && second->gain(6) == 2 && second->shared_suffix(6) == 2 && second->utility(6) == 9,
                        "direct and shared intervals do not overlap");
                const auto first = leader.ack_feedback(0, 1, SimTime{7});
                check(first && !first->expedite(4) && first->expedite(6), "do not score the leading peer's old prefix");
                leader.configure_ack_delay(SimTime{20}, raftsim::AckMode::direct);
                check(!leader.ack_feedback(0, 1, SimTime{8})->expedite(6) && leader.ack_feedback(0, 2, SimTime{8})->expedite(3),
                        "ablation removes only the shared gain");
                leader.initialize_replication_progress(7);
                check(!leader.ack_feedback(0, 1, SimTime{9})->expedite(6), "unsupported group size uses pressure only");
        }

        void check_ack_cost()
        {
                NodeState leader;
                leader.set_role(NodeRole::leader);
                leader.configure_ack_delay(SimTime{20}, raftsim::AckMode::cost);
                leader.initialize_replication_progress(5);
                leader.observe_queue(SimTime{5}, SimTime{0});
                const auto tied = leader.ack_feedback(0, 1, SimTime{5});
                check(tied && tied->busy && tied->severe == false && !tied->expedite(1) && tied->expedite(2),
                        "a tied pair needs two new entries under moderate pressure");
                leader.observe_queue(SimTime{6}, SimTime{0});
                const auto high = leader.ack_feedback(0, 2, SimTime{6});
                check(high && high->severe == true && !high->expedite(3), "severe pressure blocks a tied pair");
                for (int i = 0; i < 3; ++i) check(leader.append_log_entry({1, "write"}), "prepare cost test");
                check(leader.set_match_index(1, 3) && leader.set_match_index(2, 1), "set cost test progress");
                leader.observe_queue(SimTime{105}, SimTime{102});
                const auto last = leader.ack_feedback(0, 2, SimTime{105});
                check(last && !last->expedite(1) && !last->expedite(2) && last->expedite(3), "require two direct gains");
                check(!leader.ack_feedback(0, 3, SimTime{105})->expedite(3), "exclude redundant candidates");
                const auto mild = leader.ack_feedback(0, 2, SimTime{106});
                check(mild && mild->busy && mild->severe == false && mild->expedite(2), "severe expires independently");
        }

        void check_ack_delay_policy()
        {
                NodeState leader;
                leader.configure_ack_delay(SimTime{20}, raftsim::AckMode::rtt);
                leader.initialize_replication_progress(5);
                leader.observe_ack(1, SimTime{6});
                leader.observe_ack(2, SimTime{240});
                leader.observe_ack(3, SimTime{240});
                check(leader.ack_delay(1) == SimTime{0}, "incomplete RTT history uses immediate ACKs");
                leader.observe_ack(4, SimTime{240});
                check(leader.ack_delay(1) == SimTime{20} && leader.ack_delay(2) == SimTime{0},
                        "cap the fast peer's delay and keep the quorum boundary immediate");
                leader.observe_ack(2, SimTime{8});
                leader.observe_ack(2, SimTime{8});
                leader.observe_ack(2, SimTime{8});
                check(leader.ack_delay(1) == SimTime{15}, "recompute half slack after RTT changes");
                leader.set_current_term(2);
                check(leader.ack_delay(1) == SimTime{0}, "new term discards RTT estimates");
        }

        void check_early_ack_flush()
        {
                using namespace raftsim::events;
                for (const bool heartbeat : {false, true})
                {
                        Scheduler scheduler;
                        std::vector<NodeState> nodes(2);
                        const std::string network{"uniform"};
                        AppendEntriesRequestEvent data{SimTime{0}, 1, 0, 1, scheduler, nodes, network,
                                SimTime{10}, SimTime{11}, 7, 0, 0, {{1, "write"}}, 0};
                        data.ack_delay = SimTime{5};
                        check(handle_append_entries(data), "start pending ACK");
                        if (heartbeat)
                        {
                                const AppendEntriesRequestEvent empty{SimTime{0}, 1, 0, 1, scheduler, nodes, network,
                                        SimTime{10}, SimTime{11}, 7, 0, 0, {}, 0};
                                check(handle_append_entries(empty), "heartbeat forces early ACK");
                        }
                        else
                        {
                                for (int i = 1; i < 16; ++i)
                                {
                                        check(handle_append_entries(data), "merge repeated successes until count limit");
                                }
                        }
                        std::unique_ptr<Event> event;
                        check(!nodes[1].pending_ack() && scheduler.pop_next(event), "early flush clears pending ACK");
                        const auto* ack = dynamic_cast<const AppendEntriesResponseEvent*>(event.get());
                        check(ack && ack->match_index == 1 && ack->at == SimTime{1}, "flush highest confirmed prefix immediately");
                        check(scheduler.pop_next(event) && event->at == SimTime{5} && handle_append_entries(*event) &&
                                scheduler.pop_next(event) && event->id == raftsim::scheduler::EventId::election_timeout,
                                "superseded timer cannot send another ACK");
                }
        }

        void check_cumulative_ack()
        {
                using namespace raftsim::events;
                Scheduler scheduler;
                std::vector<NodeState> nodes(2);
                const std::string network{"uniform"};
                const auto request = [&](int at, int count, int wait, int previous = 0) {
                        auto rpc = std::make_unique<AppendEntriesRequestEvent>(SimTime{at}, 3, 0, 1, scheduler, nodes,
                                network, SimTime{10}, SimTime{11}, 7, previous, 0,
                                std::vector<NodeState::LogEntry>(count, {3, "write"}), 0);
                        rpc->ack_delay = SimTime{wait};
                        check(scheduler.schedule(std::move(rpc)), "schedule delayed request");
                };
                std::unique_ptr<Event> event;
                const auto dispatch = [&](int at) {
                        check(scheduler.pop_next(event) && scheduler.now() == SimTime{at} && handle_append_entries(*event),
                                "expected AppendEntries dispatch time");
                };
                request(0, 1, 4);
                request(1, 3, 4);
                request(2, 2, 4);
                dispatch(0);
                dispatch(1);
                dispatch(2);
                check(nodes[1].pending_ack()->count == 3, "three successes share a single deadline");
                dispatch(4);
                check(!nodes[1].pending_ack() && scheduler.pop_next(event), "timer flushes the last batch");
                const auto* ack = dynamic_cast<const AppendEntriesResponseEvent*>(event.get());
                check(ack && ack->success && ack->match_index == 3 && ack->at == SimTime{5} &&
                        ack->request_elapsed == SimTime{1}, "ACK keeps maximum prefix, original send and return delay");
                request(5, 3, 4);
                request(6, 1, 4, 8);
                dispatch(5);
                dispatch(6);
                check(scheduler.pop_next(event), "missing immediate rejection");
                ack = dynamic_cast<const AppendEntriesResponseEvent*>(event.get());
                check(ack && !ack->success && ack->at == SimTime{7}, "rejection bypasses pending success");
                nodes[1].set_current_term(4);
                dispatch(9);
                check(!nodes[1].pending_ack() && scheduler.pop_next(event) &&
                        event->id == raftsim::scheduler::EventId::election_timeout, "old timeout emits no response");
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
                check_pressure_feedback();
                check_pressure_deadline();
                check_ack_cost();
                check_joint_ack();
                check_ack_delay_policy();
                check_cumulative_ack();
                check_early_ack_flush();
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
