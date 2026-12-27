// Finding, checking and replacing functions of the running server.
#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "bds.h"

namespace patch {

// Address the server executable is loaded at
std::uintptr_t serverBase();
// True if the running server has exactly this function
bool matches(std::uintptr_t base, const bds::Fn &fn);
// The same for a function found by its name; `address` may be null
bool matches(const void *address, const bds::NamedFn &fn);

// Address of a symbol (exported or not) in the loaded library whose path ends in `library`, or null
void *symbol(const std::string &library, const std::string &name);

inline constexpr std::size_t JumpSize = 14;

// Replaces a function by another one; `original` then calls what was there before.
class Hook {
public:
    // `prologue`: bytes at the start of the target to move to the trampoline. Must be whole instructions that work at
    // any address, and at least JumpSize.
    bool install(void *target, void *replacement, std::size_t prologue = JumpSize);
    void remove();
    template <typename F>
    [[nodiscard]] F original() const { return reinterpret_cast<F>(trampoline_); }

private:
    void *target_ = nullptr;
    void *trampoline_ = nullptr;
    unsigned char saved_[JumpSize]{};
};

// Replaces one entry of a class's virtual function table.
class SlotHook {
public:
    bool install(void **slot, void *replacement);
    void remove();
    template <typename F>
    [[nodiscard]] F original() const { return reinterpret_cast<F>(original_); }

private:
    void **slot_ = nullptr;
    void *original_ = nullptr;
};

}  // namespace patch
