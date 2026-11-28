#pragma once

#if defined(_MSC_VER)
#include <intrin.h>
#endif

namespace pp {
namespace detail {

inline void cpu_relax() noexcept {
#if defined(_MSC_VER) && (defined(_M_X64) || defined(_M_IX86))
    _mm_pause();
#elif defined(__i386__) || defined(__x86_64__)
    __builtin_ia32_pause();
#else
    __asm__ __volatile__("");
#endif
}

}
}
