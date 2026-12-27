#include <algorithm>
#include <charconv>
#include <cctype>
#include <fstream>
#include <string>
#include <thread>

#include <endstone/endstone.hpp>

#include "network.h"

#ifdef BEDROCK_THREADS_SWITCH
#define THREADS_USAGE , "/threads <parts: int>"
#else
#define THREADS_USAGE
#endif

class BedrockThreads : public endstone::Plugin {
public:
    void onEnable() override
    {
        const auto settings = readSettings();
        if (const auto why = network::enable(settings, getServer().getPluginManager()); !why.empty()) {
            getLogger().error("Not active: {}. The server runs as it does without this plugin.", why);
            return;
        }
        active_ = true;
        getLogger().info("Active with {} worker thread(s).", settings.threads);
    }

    void onDisable() override
    {
        if (active_) {
            report([this](const std::string &line) { getLogger().info("{}", line); });
            network::disable();
            active_ = false;
        }
    }

    bool onCommand(endstone::CommandSender &sender, const endstone::Command &command,
                   const std::vector<std::string> &args) override
    {
        if (command.getName() != "threads") {
            return false;
        }
        if (!active_) {
            sender.sendMessage("Bedrock Threads is not active; the server log says why.");
            return true;
        }
#ifdef BEDROCK_THREADS_SWITCH
        if (!args.empty() && args[0] != "on" && args[0] != "off") {
            network::useParts(std::stoi(args[0]));
            return true;
        }
#endif
        if (!args.empty()) {
            network::useWorkers(args[0] == "on");
            sender.sendMessage(args[0] == "on" ? "Worker threads are on." : "Worker threads are off.");
            return true;
        }
        report([&](const std::string &line) { sender.sendMessage(line); });
        return true;
    }

private:
    template <typename F>
    void report(F &&say)
    {
        const auto t = network::totals();
        say(std::to_string(t.packets) + " packets collected for " + std::to_string(t.sends) + " sends; " +
            std::to_string(t.direct) + " sent the usual way; " + std::to_string(t.parallel) + " of " +
            std::to_string(t.ticks) + " deliveries and " + std::to_string(t.parallel_checks) + " of " +
            std::to_string(t.checks) + " visibility checks used several threads");
        if (t.compressed > 0) {
            say(std::to_string(t.compressed - t.compressed_late) + " of " + std::to_string(t.compressed) +
                " batches were compressed ahead on other threads");
        }
        say(t.priority ? "The game's thread goes before everything else on this machine."
                       : "The game's thread has no priority over other threads (turned off, not allowed, or under 4 cores).");
        if (t.listened) {
            say("Another plugin looks at every packet that is sent (PacketSendEvent), so packets are not collected.");
        }
        if (t.terrain_wrong) {
            say("Terrain packets written here differed from the server's, so the server writes them all. Please report this.");
        }
    }

    // plugins/bedrock_threads/config.toml: name = value, one per line
    network::Settings readSettings()
    {
        const auto cores = std::max(1U, std::thread::hardware_concurrency());
        network::Settings settings;
        settings.threads = std::min(cores - 1, 8U);
        const auto file = getDataFolder() / "config.toml";
        std::error_code ignored;
        if (!std::filesystem::exists(file, ignored)) {
            std::filesystem::create_directories(getDataFolder(), ignored);
            std::ofstream(file) << "# Worker threads besides the server's own. \"auto\" is one less than the cores, up to 8. "
                                   "0 turns them off.\nthreads = \"auto\"\n\n"
                                   "# Look players up in a table instead of walking the whole player list.\n"
                                   "fast_lookup = true\n\n"
                                   "# Collect the packets of a tick and write them to the players on the worker threads.\n"
                                   "batching = true\n\n"
                                   "# Compress what players are sent on several threads instead of one.\n"
                                   "compress = true\n\n"
                                   "# Let the thread that runs the game go before everything else on the machine. Works only if the\n"
                                   "# server runs as root (or with CAP_SYS_NICE), on 4 cores or more.\n"
                                   "priority = true\n\n"
                                   "# From 100 players on: work out what players see 10 times a second instead of 20 (an entity can\n"
                                   "# show up 50 ms later), update the locator bar 5 times a second, and compress quicker but less\n"
                                   "# (roughly 10 % more data). false leaves all of that as it is.\n"
                                   "many_players = true\n";
            return settings;
        }
        std::ifstream in(file);
        for (std::string line; std::getline(in, line);) {
            line = line.substr(0, line.find('#'));
            std::erase_if(line, [](unsigned char c) { return std::isspace(c) || c == '"'; });
            const auto equals = line.find('=');
            if (equals == std::string::npos) {
                continue;
            }
            const auto name = line.substr(0, equals), value = line.substr(equals + 1);
            unsigned number = 0;
            const auto parsed = std::from_chars(value.data(), value.data() + value.size(), number);
            const bool is_number = parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size();
            const bool is_bool = value == "true" || value == "false";
            if (name == "threads" && is_number) {
                settings.threads = std::min(number, 64U);
            }
            else if (name == "fast_lookup" && is_bool) {
                settings.fast_lookup = value == "true";
            }
            else if (name == "batching" && is_bool) {
                settings.batching = value == "true";
            }
            else if (name == "compress" && is_bool) {
                settings.compress = value == "true";
            }
            else if (name == "priority" && is_bool) {
                settings.priority = value == "true";
            }
            else if (name == "many_players" && is_bool) {
                settings.many_players = value == "true";
            }
            else if (!(name == "threads" && value == "auto")) {
                getLogger().warning("config.toml: ignored {} = {}", name, value);
            }
        }
        return settings;
    }

    bool active_ = false;
};

ENDSTONE_PLUGIN("bedrock_threads", "0.6.0", BedrockThreads)
{
    description = "Makes sending packets to many players much cheaper, and spreads part of it over several threads";
    command("threads").description("Shows what Bedrock Threads has done, or turns its worker threads on or off").usages("/threads", "/threads (on|off)<state: ThreadsState>" THREADS_USAGE).permissions("bedrock_threads.command");
    permission("bedrock_threads.command").description("Allows /threads").default_(endstone::PermissionDefault::Operator);
}
