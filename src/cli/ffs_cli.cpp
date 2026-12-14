#include "backend/memory_backend.hpp"
#include "data/pfl_layout.hpp"
#include "meta/meta_engine.hpp"

#include <iostream>
#include <string>
#include <string_view>

namespace {

void PrintUsage() {
    std::cout
        << "FFS (FStore File System) - High-Performance HPC Parallel Filesystem CLI\n\n"
        << "Usage:\n"
        << "  ffs <command> [options]\n\n"
        << "Commands:\n"
        << "  format   --master <addr> --meta-pool <pool> --hot-space <space> <fsname>\n"
        << "  mount    <fsname> <mountpoint> [--cache-dir <dir>] [--consistency cto|strict|immutable]\n"
        << "  stripe   show-default | set <path> --stripe-count <N> --stripe-size <bytes>\n"
        << "  tier     migrate <path> --to <space>\n"
        << "  quota    set <path> --space <bytes> --inodes <count>\n"
        << "  status   <fsname>\n"
        << "  selftest Run built-in in-memory POSIX metadata & PFL smoke verification\n";
}

int RunShowDefaultStripe() {
    const auto policy = ffsys::data::PflLayoutEngine::DefaultHpcPolicy();
    std::cout << "Default HPC Progressive File Layout (PFL):\n";
    for (std::size_t i = 0; i < policy.components.size(); ++i) {
        const auto& c = policy.components[i];
        std::cout << "  [" << i << "] range=[" << c.start_offset << ", "
                  << (c.end_offset == 0 ? "INF" : std::to_string(c.end_offset)) << ")"
                  << " layout=" << (c.layout_type == ffsys::LayoutType::kInline ? "INLINE" : "STRIPED")
                  << " stripes=" << c.stripe_count
                  << " stripe_size=" << c.stripe_size << "\n";
    }
    return 0;
}

int RunSelfTest() {
    ffsys::backend::InMemoryMetaStore store;
    ffsys::meta::MetaEngine meta(store, "ffs-cli-selftest");
    if (auto st = meta.Format({.fs_name = "selftest"}); !st) {
        std::cerr << "format failed: " << st.message() << "\n";
        return 1;
    }
    auto d1 = meta.Mkdir(ffsys::kRootIno, "checkpoints");
    auto d2 = meta.Mkdir(ffsys::kRootIno, "archive");
    if (!d1 || !d2) {
        std::cerr << "mkdir failed\n";
        return 1;
    }
    auto f = meta.Create(d1.value().ino, "step-001.ckpt");
    if (!f) {
        std::cerr << "create failed\n";
        return 1;
    }
    if (auto st = meta.PutInline(f.value().ino, "hello-hpc-ffs"); !st) {
        std::cerr << "put inline failed\n";
        return 1;
    }
    if (auto st = meta.Rename(d1.value().ino, "step-001.ckpt", d2.value().ino, "step-001.final"); !st) {
        std::cerr << "cross-dir rename failed: " << st.message() << "\n";
        return 1;
    }
    auto moved = meta.Lookup(d2.value().ino, "step-001.final");
    if (!moved) {
        std::cerr << "lookup after rename failed\n";
        return 1;
    }
    auto data = meta.GetInline(moved.value().child_ino);
    if (!data || data.value() != "hello-hpc-ffs") {
        std::cerr << "inline payload mismatch\n";
        return 1;
    }
    std::cout << "OK: FFS in-memory POSIX metadata & cross-dir rename selftest passed.\n";
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 2) {
        PrintUsage();
        return 0;
    }
    const std::string_view cmd = argv[1];
    if (cmd == "--help" || cmd == "-h" || cmd == "help") {
        PrintUsage();
        return 0;
    }
    if (cmd == "selftest") {
        return RunSelfTest();
    }
    if (cmd == "stripe" && argc >= 3 && std::string_view(argv[2]) == "show-default") {
        return RunShowDefaultStripe();
    }
    std::cerr << "Command '" << cmd
              << "' requires a live FStore cluster backend (build with -DFFS_ENABLE_FSTORE=ON).\n"
              << "Run 'ffs selftest' or 'ffs stripe show-default' for local verification.\n";
    return 2;
}
