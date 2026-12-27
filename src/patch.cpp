#include "patch.h"

#include <elf.h>
#include <fcntl.h>
#include <link.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cstring>

namespace patch {
namespace {

bool protect(void *address, std::size_t size, int protection)
{
    const auto page = static_cast<std::uintptr_t>(sysconf(_SC_PAGESIZE));
    const auto from = reinterpret_cast<std::uintptr_t>(address) & ~(page - 1);
    const auto to = (reinterpret_cast<std::uintptr_t>(address) + size + page - 1) & ~(page - 1);
    return mprotect(reinterpret_cast<void *>(from), to - from, protection) == 0;
}

// jmp to an absolute address: ff 25 00000000 <address>
void writeJump(unsigned char *at, const void *to)
{
    constexpr unsigned char jump[] = {0xff, 0x25, 0, 0, 0, 0};
    std::memcpy(at, jump, sizeof(jump));
    std::memcpy(at + sizeof(jump), &to, sizeof(to));
}

std::uint64_t hashOf(const void *code, std::size_t size)
{
    std::uint64_t hash = 0xcbf29ce484222325ULL;
    for (const auto *p = static_cast<const unsigned char *>(code), *end = p + size; p != end; ++p) {
        hash = (hash ^ *p) * 0x100000001b3ULL;
    }
    return hash;
}

}  // namespace

std::uintptr_t serverBase()
{
    std::uintptr_t base = 0;
    dl_iterate_phdr(
        [](dl_phdr_info *info, std::size_t, void *out) {
            *static_cast<std::uintptr_t *>(out) = info->dlpi_addr;
            return 1;  // The executable is always the first
        },
        &base);
    return base;
}

bool matches(std::uintptr_t base, const bds::Fn &fn)
{
    // Another executable may be too small to have anything at this address
    struct Range {
        std::uintptr_t from, to;
        bool readable = false;
    } range{base + fn.rva, base + fn.rva + fn.size};
    dl_iterate_phdr(
        [](dl_phdr_info *info, std::size_t, void *out) {
            auto &r = *static_cast<Range *>(out);
            for (int i = 0; i < info->dlpi_phnum; ++i) {
                const auto &ph = info->dlpi_phdr[i];
                const auto start = info->dlpi_addr + ph.p_vaddr;
                if (ph.p_type == PT_LOAD && (ph.p_flags & PF_X) && r.from >= start && r.to <= start + ph.p_memsz) {
                    r.readable = true;
                }
            }
            return 1;
        },
        &range);
    return range.readable && hashOf(reinterpret_cast<const void *>(range.from), fn.size) == fn.hash;
}

bool matches(const void *address, const bds::NamedFn &fn)
{
    return address && hashOf(address, fn.size) == fn.hash;
}

void *symbol(const std::string &library, const std::string &name)
{
    struct Search {
        const std::string &library;
        std::string path{};
        std::uintptr_t base = 0;
    } search{library};
    dl_iterate_phdr(
        [](dl_phdr_info *info, std::size_t, void *out) {
            auto &s = *static_cast<Search *>(out);
            if (!std::string(info->dlpi_name).ends_with(s.library)) {
                return 0;
            }
            s.path = info->dlpi_name;
            s.base = info->dlpi_addr;
            return 1;
        },
        &search);
    if (search.path.empty()) {
        return nullptr;
    }

    const int fd = open(search.path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        return nullptr;
    }
    struct stat st {};
    void *map = fstat(fd, &st) == 0 ? mmap(nullptr, st.st_size, PROT_READ, MAP_PRIVATE, fd, 0) : MAP_FAILED;
    close(fd);
    if (map == MAP_FAILED) {
        return nullptr;
    }
    void *found = nullptr;
    const auto *file = static_cast<const char *>(map);
    const auto *header = reinterpret_cast<const ElfW(Ehdr) *>(file);
    const auto *sections = reinterpret_cast<const ElfW(Shdr) *>(file + header->e_shoff);
    for (int i = 0; i < header->e_shnum && !found; ++i) {
        if (sections[i].sh_type != SHT_SYMTAB && sections[i].sh_type != SHT_DYNSYM) {
            continue;
        }
        const auto *symbols = reinterpret_cast<const ElfW(Sym) *>(file + sections[i].sh_offset);
        const auto *names = file + sections[sections[i].sh_link].sh_offset;
        for (std::size_t s = 0; s < sections[i].sh_size / sizeof(ElfW(Sym)); ++s) {
            if (symbols[s].st_shndx != SHN_UNDEF && name == names + symbols[s].st_name) {
                found = reinterpret_cast<void *>(search.base + symbols[s].st_value);
                break;
            }
        }
    }
    munmap(map, st.st_size);
    return found;
}

bool Hook::install(void *target, void *replacement, std::size_t prologue)
{
    const auto size = prologue + JumpSize;
    void *code = mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (code == MAP_FAILED) {
        return false;
    }
    std::memcpy(code, target, prologue);
    writeJump(static_cast<unsigned char *>(code) + prologue, static_cast<unsigned char *>(target) + prologue);
    if (!protect(code, size, PROT_READ | PROT_EXEC) ||
        !protect(target, JumpSize, PROT_READ | PROT_WRITE | PROT_EXEC)) {
        munmap(code, size);
        return false;
    }
    std::memcpy(saved_, target, sizeof(saved_));
    trampoline_ = code;
    target_ = target;
    writeJump(static_cast<unsigned char *>(target), replacement);
    protect(target, JumpSize, PROT_READ | PROT_EXEC);
    return true;
}

void Hook::remove()
{
    if (!target_) {
        return;
    }
    protect(target_, JumpSize, PROT_READ | PROT_WRITE | PROT_EXEC);
    std::memcpy(target_, saved_, sizeof(saved_));
    protect(target_, JumpSize, PROT_READ | PROT_EXEC);
    munmap(trampoline_, JumpSize * 2);  // Always less than a page
    target_ = trampoline_ = nullptr;
}

bool SlotHook::install(void **slot, void *replacement)
{
    if (!protect(slot, sizeof(*slot), PROT_READ | PROT_WRITE)) {
        return false;
    }
    slot_ = slot;
    original_ = *slot;
    *slot = replacement;
    protect(slot, sizeof(*slot), PROT_READ);
    return true;
}

void SlotHook::remove()
{
    if (!slot_) {
        return;
    }
    protect(slot_, sizeof(*slot_), PROT_READ | PROT_WRITE);
    *slot_ = original_;
    protect(slot_, sizeof(*slot_), PROT_READ);
    slot_ = nullptr;
}

}  // namespace patch
