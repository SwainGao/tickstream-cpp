#include "tickstream/version.hpp"

#ifndef TS_VERSION_STRING
#define TS_VERSION_STRING "0.1.0"
#endif

namespace tickstream {
const char* version() noexcept { return TS_VERSION_STRING; }
}  // namespace tickstream
