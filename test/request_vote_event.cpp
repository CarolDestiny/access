#include "request_vote_event.hpp"

#include "config.hpp"
#include "election_timeout_event.hpp"

#include <exception>
#include <filesystem>
#include <fstream>
#include <iostream>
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
                                name << "raftsim-request-vote-test-" << std::hex << random() << random();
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

        void check_request_vote_flow()
        {
                Scheduler scheduler;
                std::vector<NodeState> nodes(5);
                const std::string network_name{"uniform"};
                nodes[0].set_role(NodeRole::candidate);
                nodes[0].set_current_term(1);
                nodes[0].set_voted_for(0);
                nodes[0].record_vote(0);

                check(raftsim::events::send_request_vote(scheduler, nodes, network_name, SimTime{10}, SimTime{10}, 5, 0, 1, 1), "send RequestVote request");
                check(!raftsim::events::send_request_vote(scheduler, nodes, network_name, SimTime{10}, SimTime{10}, 5, 0, 0, 1), "reject self-targeted request");
                check(!raftsim::events::send_request_vote(scheduler, nodes, network_name, SimTime{10}, SimTime{10}, 5, 0, 1, 2), "reject request for a different term");

                std::unique_ptr<Event> event;
                check(scheduler.pop_next(event) && event->id == raftsim::scheduler::EventId::request_vote_request, "pop RequestVote request");
                check(raftsim::events::handle_request_vote(*event), "handle RequestVote request");
                check(nodes[1].voted_for() == 0 && nodes[1].election_timer_generation() == 1, "voter grants one vote and resets timeout");

                check(scheduler.pop_next(event) && event->id == raftsim::scheduler::EventId::request_vote_response, "pop RequestVote response");
                std::unique_ptr<Event> timeout_event;
                check(scheduler.pop_next(timeout_event) && timeout_event->id == raftsim::scheduler::EventId::election_timeout, "voter timeout is rescheduled");
                check(raftsim::events::handle_request_vote(*event), "handle granted response");
                check(nodes[0].role() == NodeRole::candidate && nodes[0].votes_received().size() == 2, "candidate records the granted vote");

                check(raftsim::events::send_request_vote(scheduler, nodes, network_name, SimTime{10}, SimTime{10}, 5, 0, 2, 1), "send second RequestVote request");
                check(scheduler.pop_next(event) && event->id == raftsim::scheduler::EventId::request_vote_request, "pop second RequestVote request");
                check(raftsim::events::handle_request_vote(*event), "handle second RequestVote request");
                while (scheduler.pop_next(event) && event->id != raftsim::scheduler::EventId::request_vote_response)
                {
                }
                check(event && raftsim::events::handle_request_vote(*event), "handle second granted response");
                check(nodes[0].role() == NodeRole::leader, "candidate becomes leader after majority");
        }

        void check_log_freshness()
        {
                using namespace raftsim::events;
                const auto check_vote = [](std::uint64_t candidate_term, std::uint64_t candidate_length,
                                           std::uint64_t voter_term, std::uint64_t voter_length,
                                           bool granted, bool append_after_send = false)
                {
                        Scheduler scheduler;
                        std::vector<NodeState> nodes(5);
                        const std::string network_name{"uniform"};
                        nodes[0].set_role(NodeRole::candidate);
                        nodes[0].set_current_term(4);
                        nodes[1].set_role(NodeRole::candidate);
                        nodes[1].set_current_term(3);
                        nodes[1].set_voted_for(1);
                        for (std::uint64_t i = 0; i < candidate_length; ++i)
                        {
                                check(nodes[0].append_log_entry({candidate_term, "candidate"}), "append candidate entry");
                        }
                        for (std::uint64_t i = 0; i < voter_length; ++i)
                        {
                                check(nodes[1].append_log_entry({voter_term, "voter"}), "append voter entry");
                        }

                        check(send_request_vote(scheduler, nodes, network_name, SimTime{10}, SimTime{10}, 5, 0, 1, 4), "send freshness check request");
                        if (append_after_send)
                        {
                                check(nodes[0].append_log_entry({4, "late entry"}), "change candidate log after sending");
                        }

                        std::unique_ptr<Event> event;
                        check(scheduler.pop_next(event), "pop freshness check request");
                        const auto* request = dynamic_cast<const RequestVoteRequestEvent*>(event.get());
                        check(request && request->last_log_term == candidate_term && request->last_log_index == candidate_length,
                                "request captures the candidate log at send time");
                        check(handle_request_vote(*request), "handle freshness check request");
                        check(nodes[1].current_term() == 4 && nodes[1].role() == NodeRole::follower,
                                "higher term still updates the voter on rejection");
                        check((granted ? nodes[1].voted_for() == 0 : !nodes[1].voted_for()) &&
                                nodes[1].election_timer_generation() == (granted ? 1u : 0u),
                                "only a granted vote records the candidate and resets the timeout");
                        check(scheduler.pop_next(event), "pop freshness check response");
                        const auto* response = dynamic_cast<const RequestVoteResponseEvent*>(event.get());
                        check(response && response->term == 4 && response->vote_granted == granted, "reply with expected log freshness decision");
                };

                check_vote(0, 0, 1, 1, false);
                check_vote(1, 3, 2, 1, false, true);
                check_vote(2, 1, 1, 3, true);
                check_vote(2, 1, 2, 2, false);
                check_vote(2, 2, 2, 2, true);
                check_vote(2, 3, 2, 2, true);
        }

        void check_timeout_after_rejected_vote()
        {
                using namespace raftsim::events;
                for (const auto original_role : {NodeRole::leader, NodeRole::follower})
                {
                        Scheduler scheduler;
                        std::vector<NodeState> nodes(5);
                        const std::string network_name{"uniform"};
                        auto& voter = nodes[0];
                        voter.set_role(original_role);
                        voter.set_current_term(1);
                        check(voter.append_log_entry({1, "newer entry"}), "seed voter log");
                        check(send_election_timeout(scheduler, nodes, network_name, SimTime{5}, SimTime{5}, 7, 0, 0),
                                "queue original timeout");
                        if (original_role == NodeRole::leader)
                        {
                                voter.increment_election_timer_generation();
                        }

                        const RequestVoteRequestEvent request{SimTime{0}, 2, 1, 0, 0, 0, scheduler, nodes,
                                network_name, SimTime{10}, SimTime{10}, 7};
                        check(handle_request_vote(request) && voter.role() == NodeRole::follower && voter.current_term() == 2,
                                "higher-term vote request leaves receiver as follower");
                        std::unique_ptr<Event> event;
                        check(scheduler.pop_next(event), "pop vote response");
                        const auto* response = dynamic_cast<const RequestVoteResponseEvent*>(event.get());
                        check(response && !response->vote_granted, "reject the stale candidate");
                        check(scheduler.pop_next(event) && event->at == SimTime{5} && handle_election_timeout(*event),
                                "process original timeout");
                        if (original_role == NodeRole::leader)
                        {
                                check(voter.role() == NodeRole::follower && voter.current_term() == 2, "old leader timeout stays invalid");
                                check(scheduler.pop_next(event) && event->at == SimTime{10} && handle_election_timeout(*event),
                                        "process timeout scheduled on step-down");
                        }
                        check(voter.role() == NodeRole::candidate && voter.current_term() == 3,
                                "follower starts an election at its valid timeout");
                }
        }

        void check_timeout_after_higher_term_vote_response()
        {
                using namespace raftsim::events;
                Scheduler scheduler;
                std::vector<NodeState> nodes(5);
                const std::string network_name{"uniform"};
                auto& leader = nodes[0];
                leader.set_role(NodeRole::leader);
                leader.set_current_term(1);
                leader.increment_election_timer_generation();
                const RequestVoteResponseEvent response{SimTime{0}, 2, 0, 1, false, scheduler, nodes,
                        network_name, SimTime{10}, SimTime{10}, 7};
                check(handle_request_vote(response) && leader.role() == NodeRole::follower && leader.current_term() == 2,
                        "higher-term vote response demotes leader");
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
                check_request_vote_flow();
                check_log_freshness();
                check_timeout_after_rejected_vote();
                check_timeout_after_higher_term_vote_response();
                return 0;
        }
        catch (const std::exception& error)
        {
                std::cerr << "RequestVote event test failed: " << error.what() << '\n';
                return 1;
        }
}
