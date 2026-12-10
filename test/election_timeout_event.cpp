#include "election_timeout_event.hpp"

#include "config.hpp"
#include "request_vote_event.hpp"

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
        using raftsim::NodeId;
        using raftsim::NodeRole;
        using raftsim::NodeState;
        using raftsim::events::ElectionTimeoutEvent;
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
                                name << "raftsim-election-event-test-" << std::hex << random() << random();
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

        void check_node_log_progress()
        {
                NodeState node;
                check(node.append_log_entry({.term = 1, .command = "write-1"}), "append first log entry");
                check(node.append_log_entry({.term = 2, .command = "write-2"}), "append second log entry");
                check(node.log().size() == 2 && node.log()[1].term == 2 && node.log()[1].command == "write-2", "read appended log entries");
                check(!node.set_commit_index(3), "cannot commit beyond the log");
                check(node.set_commit_index(2), "advance commit index within log");
                check(!node.set_last_applied(3), "cannot apply beyond committed entries");
                check(node.set_last_applied(1), "advance last applied within committed entries");
                node.initialize_replication_progress(3);
                check(node.next_index().size() == 3 && node.next_index()[0] == 3 && node.match_index()[0] == 0, "initialize leader replication progress");
                check(node.set_match_index(1, 1) && node.set_next_index(1, 2), "advance follower replication progress");
                check(!node.set_match_index(1, 0) && !node.set_next_index(1, 4), "reject invalid replication progress");
        }

        void check_event_fields()
        {
                Scheduler scheduler;
                std::vector<NodeState> nodes(4);
                const std::string network_name{"uniform"};
                const ElectionTimeoutEvent event{SimTime{275}, NodeId{3}, 12, scheduler, nodes, network_name, SimTime{10}, SimTime{20}, 1};
                check(event.at == SimTime{275}, "event time is initialized in the base class");
                check(event.node == NodeId{3}, "node identifier is stored");
                check(event.generation == 12, "timer generation is stored");
                check(event.nodes == &nodes && event.scheduler == &scheduler, "event stores runtime interfaces");
        }

        void check_polymorphic_destruction()
        {
                Scheduler scheduler;
                std::vector<NodeState> nodes(2);
                const std::string network_name{"uniform"};
                std::unique_ptr<Event> event = std::make_unique<ElectionTimeoutEvent>(SimTime{410}, NodeId{1}, 7, scheduler, nodes, network_name, SimTime{10}, SimTime{20}, 1);
                check(event->at == SimTime{410}, "derived event can be owned through the base type");
                event.reset();
        }

        void check_election_timeout_sends_vote_requests()
        {
                Scheduler scheduler;
                std::vector<NodeState> nodes(3);
                const std::string network_name{"uniform"};
                check(raftsim::events::send_election_timeout(scheduler, nodes, network_name, SimTime{10}, SimTime{10}, 7, 0, 0), "schedule initial election timeout");

                std::unique_ptr<Event> event;
                check(scheduler.pop_next(event), "pop election timeout");
                check(raftsim::events::handle_election_timeout(*event), "handle election timeout");
                check(nodes[0].role() == NodeRole::candidate && nodes[0].current_term() == 1, "timeout starts a new election term");
                check(nodes[0].voted_for() == NodeId{0}, "candidate votes for itself");

                std::size_t request_count{};
                while (scheduler.pop_next(event))
                {
                        if (event->id == raftsim::scheduler::EventId::request_vote_request)
                        {
                                ++request_count;
                        }
                }
                check(request_count == 2, "candidate sends one request to each other node");
        }
}

int main()
{
        try
        {
                ConfigFixture config;
                check_node_log_progress();
                check_event_fields();
                check_polymorphic_destruction();
                check_election_timeout_sends_vote_requests();
                return 0;
        }
        catch (const std::exception& error)
        {
                std::cerr << "Election timeout event test failed: " << error.what() << '\n';
                return 1;
        }
}
