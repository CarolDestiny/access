#include "config.hpp"
#include "network_delay.hpp"

#include <chrono>
#include <iostream>
#include <random>
#include <stdexcept>

namespace {
        using namespace std::chrono_literals;
        using raftsim::network_delay::delivery_delay;

        void check(bool passed, const char* message)
        {
                if (!passed)
                {
                        throw std::runtime_error(message);
                }
        }
}

int main(int argc, char** argv)
{
        try
        {
                std::mt19937_64 random{42};
                auto replay = random;
                std::chrono::milliseconds delay{99};
                check(!delivery_delay("asymmetric", 0, 3, random, delay) && delay == 99ms && random == replay,
                        "unloaded config leaves output and random engine unchanged");
                check(argc == 2 && raftsim::config::onload({.path = argv[1]}), "load scenario configuration");
                check(!delivery_delay("missing", 0, 0, random, delay) &&
                        !delivery_delay("asymmetric", 5, 0, random, delay) && delay == 99ms && random == replay,
                        "invalid inputs leave output and random engine unchanged");
                check(delivery_delay("asymmetric", 0, 0, random, delay) && delay == 0ms && random == replay,
                        "local delivery has no delay and does not sample");

                check(delivery_delay("fixed", 0, 1, random, delay) && delay == 7ms && random == replay,
                        "zero jitter preserves the base delay and does not sample");

                bool saw_variation = false;
                std::chrono::milliseconds first{};
                for (int i = 0; i < 32; ++i)
                {
                        std::chrono::milliseconds repeated{};
                        check(delivery_delay("asymmetric", 3, 4, random, delay) && delay >= 1ms && delay <= 5ms,
                                "cross-node jitter stays within configured bounds");
                        check(delivery_delay("asymmetric", 3, 4, replay, repeated) && delay == repeated,
                                "the same seed reproduces the sequence");
                        if (i == 0)
                        {
                                first = delay;
                        }
                        saw_variation |= delay != first;
                }
                check(saw_variation, "successive sends on the same link can have different delays");
                check(delivery_delay("asymmetric", 0, 3, random, delay) && delay >= 118ms && delay <= 122ms,
                        "use the configured base for each link");
                check(delivery_delay("asymmetric", 3, 0, random, delay) && delay >= 78ms && delay <= 82ms,
                        "reverse direction uses a different base");
                bool reached_zero = false;
                bool reached_max = false;
                for (int i = 0; i < 64; ++i)
                {
                        check(delivery_delay("small_base", 0, 1, random, delay) && delay >= 0ms && delay <= 5ms,
                                "negative sampled delays are clamped to zero");
                        reached_zero |= delay == 0ms;
                        check(delivery_delay("large_base", 0, 1, random, delay), "sample a representable large delay");
                        reached_max |= delay == std::chrono::milliseconds::max();
                }
                check(reached_zero && reached_max, "both saturation boundaries are exercised");
                check(raftsim::config::unload(), "unload configuration");
                return 0;
        }
        catch (const std::exception& error)
        {
                std::cerr << "Network delay test failed: " << error.what() << '\n';
                return 1;
        }
}
