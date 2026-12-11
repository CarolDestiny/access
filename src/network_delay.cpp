#include "network_delay.hpp"

#include "config.hpp"

#include <type_traits>

namespace raftsim::network_delay {
        bool delivery_delay(
                std::string_view network,
                NodeId from,
                NodeId to,
                std::mt19937_64& random,
                std::chrono::milliseconds& out
        )
        {
                using Milliseconds = std::chrono::milliseconds;
                using UnsignedRep = std::make_unsigned_t<Milliseconds::rep>;
                Milliseconds base{};
                if (!config::base_delay(network, from, to, base))
                {
                        return false;
                }
                if (from == to)
                {
                        out = Milliseconds::zero();
                        return true;
                }

                Milliseconds jitter{};
                if (!config::get_jitter(network, jitter))
                {
                        return false;
                }
                if (jitter == Milliseconds::zero())
                {
                        out = base;
                        return true;
                }

                // The full signed jitter interval may not fit in a signed millisecond count.
                const auto amplitude = static_cast<UnsignedRep>(jitter.count());
                std::uniform_int_distribution<UnsignedRep> sample{0, amplitude * 2};
                const auto draw = sample(random);
                if (draw < amplitude)
                {
                        const Milliseconds reduction{static_cast<Milliseconds::rep>(amplitude - draw)};
                        out = reduction > base ? Milliseconds::zero() : base - reduction;
                }
                else
                {
                        const Milliseconds increase{static_cast<Milliseconds::rep>(draw - amplitude)};
                        out = increase > Milliseconds::max() - base ? Milliseconds::max() : base + increase;
                }
                return true;
        }
}
