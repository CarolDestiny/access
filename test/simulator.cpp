#include "simulator.hpp"

#include "config.hpp"

#include <filesystem>
#include <fstream>
#include <iostream>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <system_error>

namespace {
        namespace fs = std::filesystem;

        void check(bool passed, const char* message)
        {
                if (!passed)
                {
                        throw std::runtime_error(message);
                }
        }

        class TempDirectory {
        public:
                TempDirectory()
                {
                        const auto root = fs::temp_directory_path();
                        std::random_device random;
                        for (int attempt = 0; attempt < 16; ++attempt)
                        {
                                std::ostringstream name;
                                name << "raftsim-simulator-test-" << std::hex << random() << random();
                                auto candidate = root / name.str();
                                if (fs::create_directory(candidate))
                                {
                                        path_ = std::move(candidate);
                                        return;
                                }
                        }
                        throw std::runtime_error("could not create a unique temporary directory");
                }

                TempDirectory(const TempDirectory&) = delete;
                TempDirectory& operator=(const TempDirectory&) = delete;

                ~TempDirectory()
                {
                        std::error_code error;
                        fs::remove_all(path_, error);
                }

                std::string write_config() const
                {
                        const auto file = path_ / "scenario.json";
                        std::ofstream output{file, std::ios::binary};
                        output.exceptions(std::ios::failbit | std::ios::badbit);
                        output << R"json({
    "cluster": {
        "nodes": 5,
        "seed": 17,
        "election_timeout_ms": [10, 11],
        "heartbeat_interval_ms": 5
    },
    "networks": {
        "uniform": { "delay_ms": 1, "jitter_ms": 0 }
    },
    "scenarios": {
        "valid": {
            "network": "uniform",
            "workload": { "writes": 2, "interval_ms": 10 },
            "max_time_ms": 1000,
            "faults": []
        }
    }
})json";
                        output.close();
                        return file.string();
                }

        private:
                fs::path path_;
        };

        void check_simulator_lifecycle()
        {
                raftsim::Simulator simulator;
                check(!simulator.exec(), "exec before init fails");
                check(!simulator.init("missing"), "unknown scenario fails initialization");

                const TempDirectory temp;
                check(raftsim::config::onload({.path = temp.write_config()}), "load isolated test configuration");
                check(simulator.init("valid"), "initialize valid scenario");
                std::ostringstream output;
                auto* original_output = std::cerr.rdbuf(output.rdbuf());
                const bool first_run_completed = simulator.exec();
                std::cerr.rdbuf(original_output);
                check(first_run_completed, "exec processes stop event and completes");
                check(output.str().find("started election for term 1") != std::string::npos, "election timeout reaches candidate state");
                check(output.str().find("became leader for term 1") != std::string::npos, "candidate receives majority and becomes leader");

                check(simulator.init("valid"), "simulator can be reinitialized for another run");
                check(simulator.exec(), "reinitialized simulator completes");
                check(raftsim::config::unload(), "unload isolated test configuration");
        }
}

int main()
{
        try
        {
                check_simulator_lifecycle();
                return 0;
        }
        catch (const std::exception& error)
        {
                std::cerr << "Simulator test failed: " << error.what() << '\n';
                return 1;
        }
}
