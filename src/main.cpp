#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "fault.h"
#include "logging.h"
#include "raft_node.h"
#include "state_machine.h"
#include "storage.h"
#include "telemetry.h"
#include "transport.h"

using namespace raft;

namespace {

std::atomic<bool> g_stop{false};

void on_signal(int) { g_stop = true; }

std::vector<PeerInfo> load_cluster(const std::string& path) {
  std::vector<PeerInfo> cluster;
  std::ifstream file(path);
  std::string line;
  while (std::getline(file, line)) {
    if (line.empty() || line[0] == '#') continue;
    std::istringstream stream(line);
    PeerInfo peer;
    if (stream >> peer.id >> peer.host >> peer.port) cluster.push_back(peer);
  }
  return cluster;
}

const PeerInfo* find_peer(const std::vector<PeerInfo>& cluster, int id) {
  for (const PeerInfo& peer : cluster) {
    if (peer.id == id) return &peer;
  }
  return nullptr;
}

bool split_address(const std::string& address, std::string& host, int& port) {
  auto colon = address.find(':');
  if (colon == std::string::npos) return false;
  host = address.substr(0, colon);
  port = std::atoi(address.substr(colon + 1).c_str());
  return port > 0;
}

// Sends commands to whichever node is currently leader, following redirects and
// remembering the answer so later commands go straight there.
class ClientRouter {
 public:
  std::string send(const std::vector<PeerInfo>& cluster, const std::string& command) {
    std::vector<std::string> targets;
    if (!leader_.empty()) targets.push_back(leader_);
    for (const PeerInfo& peer : cluster) {
      if (peer.address() != leader_) targets.push_back(peer.address());
    }

    const Message request{kMsgClient, {command}};
    for (size_t hop = 0; hop < targets.size() && hop < 8; ++hop) {
      std::string host;
      int port = 0;
      if (!split_address(targets[hop], host, port)) continue;

      // Longer than the node's own commit timeout, so we get its real answer
      // rather than a socket timeout.
      Message reply;
      if (!tcp_call(host, port, request, reply, 4000)) continue;
      if (reply.type != "CLIENTR") continue;

      const std::string& status = reply.at(0);
      if (status == "OK") {
        leader_ = targets[hop];
        return reply.at(1);
      }
      if (status == "REDIRECT" && !reply.at(1).empty()) {
        leader_ = reply.at(1);
        targets.push_back(reply.at(1));
        continue;
      }
      if (status == "ERR") return "ERR " + reply.at(1);
    }
    return "ERR no leader reachable";
  }

 private:
  std::string leader_;
};

// Local node first (no network hop when we are the leader), then the cluster.
std::string execute(RaftNode* node, ClientRouter& router, const std::vector<PeerInfo>& cluster,
                    const std::string& command) {
  if (node != nullptr) {
    ClientResult local = node->submit(command);
    if (local.ok) return local.value;
    if (!local.redirect) return "ERR " + local.error;
  }
  return router.send(cluster, command);
}

void print_local_status(RaftNode& node) {
  NodeStatus s = node.status();
  std::cout << "node=" << s.node_id << "  role=" << role_name(s.role) << "  term=" << s.term
            << "  commit=" << s.commit_index << "  applied=" << s.last_applied
            << "  log=" << s.log_size << "  voted_for=" << s.voted_for
            << "  leader=" << s.leader_id << "  keys=" << s.keys
            << "  alive=" << (s.alive ? "yes" : "no") << "\n";
}

// Asks every node in the cluster for its status over the normal client port.
void print_cluster_status(const std::vector<PeerInfo>& cluster) {
  for (const PeerInfo& peer : cluster) {
    Message reply;
    if (tcp_call(peer.host, peer.port, Message{kMsgStatus, {}}, reply, 1000) &&
        reply.type == "STATUSR") {
      std::cout << "  node " << peer.id << " (" << peer.address() << ")  " << reply.at(0) << "\n";
    } else {
      std::cout << "  node " << peer.id << " (" << peer.address() << ")  unreachable\n";
    }
  }
}

void print_help(bool client_only) {
  std::cout << "commands:\n"
            << "  set <key> <value>   replicate a write through the log\n"
            << "  get <key>           linearizable read (goes through the log)\n"
            << "  delete <key>        replicate a delete\n"
            << "  status              show cluster state\n";
  if (!client_only) {
    std::cout << "  dump                show this node's key-value contents\n"
              << "  kill                simulate a crash (stop answering RPCs)\n"
              << "  revive              come back online\n"
              << "  debug on|off|all    live commentary (all = include heartbeats)\n";
  }
  std::cout << "  help / exit\n";
}

void run_shell(RaftNode* node, StateMachine* kv, const std::vector<PeerInfo>& cluster) {
  const bool client_only = node == nullptr;
  ClientRouter router;
  print_help(client_only);

  std::string line;
  while (!g_stop) {
    std::cout << (client_only ? "client> " : "raft> ") << std::flush;
    if (!std::getline(std::cin, line)) break;

    std::istringstream stream(line);
    std::string verb;
    if (!(stream >> verb)) continue;

    if (verb == "exit" || verb == "quit") break;

    if (verb == "help") {
      print_help(client_only);
    } else if (verb == "status") {
      if (node != nullptr) print_local_status(*node);
      print_cluster_status(cluster);
    } else if (verb == "kill" && node != nullptr) {
      node->set_alive(false);
      std::cout << "node is now DOWN\n";
    } else if (verb == "revive" && node != nullptr) {
      node->set_alive(true);
      std::cout << "node is now UP\n";
    } else if (verb == "debug" && node != nullptr) {
      std::string mode;
      stream >> mode;
      if (mode == "on") {
        node->set_debug(debug::kOn);
        std::cout << "debug logging on\n";
      } else if (mode == "all" || mode == "verbose") {
        node->set_debug(debug::kVerbose);
        std::cout << "debug logging on, including heartbeats\n";
      } else if (mode == "off") {
        node->set_debug(debug::kOff);
        std::cout << "debug logging off\n";
      } else {
        std::cout << "usage: debug on|off|all\n";
      }
    } else if (verb == "dump" && kv != nullptr) {
      for (const auto& [key, value] : kv->snapshot()) {
        std::cout << "  " << key << " = " << value << "\n";
      }
    } else if (verb == "set") {
      std::string key, value;
      stream >> key;
      std::getline(stream, value);
      if (!value.empty() && value[0] == ' ') value.erase(0, 1);
      if (key.empty() || value.empty()) {
        std::cout << "usage: set <key> <value>\n";
      } else {
        std::cout << execute(node, router, cluster, make_command("SET", key, value)) << "\n";
      }
    } else if (verb == "get" || verb == "delete") {
      std::string key;
      stream >> key;
      if (key.empty()) {
        std::cout << "usage: " << verb << " <key>\n";
      } else {
        const std::string op = verb == "get" ? "GET" : "DELETE";
        std::cout << execute(node, router, cluster, make_command(op, key)) << "\n";
      }
    } else {
      std::cout << "unknown command; type help\n";
    }
  }
}

void print_usage(const char* program) {
  std::cerr << "usage:\n"
            << "  " << program
            << " --id <n> [--config cluster.conf] [--data-dir .] [--no-shell]"
            << "\n           [--debug|--debug-all] [--log <file>|--no-log]"
            << "\n           [--profile lan|wifi|slow] [--heartbeat ms] [--rpc-timeout ms]"
            << "\n           [--election-min ms] [--election-max ms] [--quorum-window ms]"
            << "\n           [--client-timeout ms] [--snapshot-every entries] [--no-prevote]"
            << "\n           [--fault-injection] [--shards n --shard-group g]"
            << "\n  " << program << " --client [--config cluster.conf]"
            << "\n\nrun a node, or connect to an existing cluster as a client"
            << "\nuse --profile wifi on a wireless network; all nodes must match\n";
}

}  // namespace

int main(int argc, char** argv) {
  int id = 0;
  std::string config = "cluster.conf";
  std::string data_dir = ".";
  bool shell = true;
  bool client_only = false;
  int debug_level = debug::kOff;
  std::string log_file;
  bool no_log = false;
  std::string profile = "lan";
  Timing timing;
  long long snapshot_every = 1000;
  bool prevote = true;
  bool fault_injection = false;
  bool unsafe_local_reads = false;
  int shards = 0;
  int shard_group = 1;

  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    if (arg == "--id" && i + 1 < argc) {
      id = std::atoi(argv[++i]);
    } else if (arg == "--config" && i + 1 < argc) {
      config = argv[++i];
    } else if (arg == "--data-dir" && i + 1 < argc) {
      data_dir = argv[++i];
    } else if (arg == "--no-shell") {
      shell = false;
    } else if (arg == "--client") {
      client_only = true;
    } else if (arg == "--debug") {
      debug_level = debug::kOn;
    } else if (arg == "--debug-all") {
      debug_level = debug::kVerbose;
    } else if (arg == "--log" && i + 1 < argc) {
      log_file = argv[++i];
    } else if (arg == "--no-log") {
      no_log = true;
    } else if (arg == "--profile" && i + 1 < argc) {
      profile = argv[++i];
      if (!timing_profile(profile, timing)) {
        std::cerr << "unknown profile '" << profile << "' (use lan, wifi or slow)\n";
        return 1;
      }
    } else if (arg == "--heartbeat" && i + 1 < argc) {
      timing.heartbeat_ms = std::atoi(argv[++i]);
    } else if (arg == "--rpc-timeout" && i + 1 < argc) {
      timing.rpc_timeout_ms = std::atoi(argv[++i]);
    } else if (arg == "--election-min" && i + 1 < argc) {
      timing.election_min_ms = std::atoi(argv[++i]);
    } else if (arg == "--election-max" && i + 1 < argc) {
      timing.election_max_ms = std::atoi(argv[++i]);
    } else if (arg == "--quorum-window" && i + 1 < argc) {
      timing.quorum_window_ms = std::atoi(argv[++i]);
    } else if (arg == "--client-timeout" && i + 1 < argc) {
      timing.client_timeout_ms = std::atoi(argv[++i]);
    } else if (arg == "--fault-injection") {
      fault_injection = true;
    } else if (arg == "--shards" && i + 1 < argc) {
      shards = std::atoi(argv[++i]);
    } else if (arg == "--shard-group" && i + 1 < argc) {
      shard_group = std::atoi(argv[++i]);
    } else if (arg == "--unsafe-local-reads") {
      unsafe_local_reads = true;  // test only: see RaftNode::set_unsafe_local_reads
    } else if (arg == "--no-prevote") {
      prevote = false;
    } else if (arg == "--snapshot-every" && i + 1 < argc) {
      snapshot_every = std::atoll(argv[++i]);
    } else {
      print_usage(argv[0]);
      return 1;
    }
  }

  std::vector<PeerInfo> cluster = load_cluster(config);
  if (cluster.empty()) {
    std::cerr << "no nodes found in " << config << "\n";
    return 1;
  }

  std::signal(SIGINT, on_signal);
#ifdef SIGPIPE
  std::signal(SIGPIPE, SIG_IGN);  // POSIX only: a dead peer must not kill us
#endif
  socket_startup();

  // Client mode: no local node, no state, no ports to bind.
  if (client_only) {
    std::cout << "raftkv client — cluster from " << config << "\n";
    for (const PeerInfo& peer : cluster) {
      std::cout << "  node " << peer.id << " at " << peer.address() << "\n";
    }
    run_shell(nullptr, nullptr, cluster);
    return 0;
  }

  const PeerInfo* self = find_peer(cluster, id);
  if (self == nullptr) {
    if (id == 0) print_usage(argv[0]);
    else std::cerr << "node id " << id << " not found in " << config << "\n";
    return 1;
  }

  std::signal(SIGTERM, on_signal);
  debug::set_console_level(static_cast<debug::Level>(debug_level));

  // The Raft log is written to file by default, so there is always a record of
  // what was appended and what committed: `tail -f <file>`.
  std::string log_path = log_file;
  if (log_path.empty() && !no_log) log_path = data_dir + "/node" + std::to_string(id) + ".log";
  if (!log_path.empty() && !entrylog::open(log_path, id)) {
    std::cerr << "warning: cannot write log file " << log_path << "\n";
    log_path.clear();
  }

  // Reject settings that would make the cluster fight itself.
  std::vector<std::string> timing_notes;
  validate_timing(timing, timing_notes);
  for (const std::string& note : timing_notes) std::cout << "note: " << note << "\n";

  Storage storage(data_dir + "/raft_node_" + std::to_string(id) + ".bin");
  // Every node of one replica group must agree on --shards and --shard-group.
  StateMachine kv(shards, shard_group);
  // With --fault-injection every RPC between nodes goes through a layer that
  // can drop, delay or partition it on command (FAULT messages); see fault.h.
  TcpTransport tcp(id, cluster);
  FaultyTransport faulty(id, cluster, &tcp);
  Transport& transport = fault_injection ? static_cast<Transport&>(faulty) : tcp;
  RaftNode node(id, cluster, &storage, &kv, &transport, timing);
  node.set_snapshot_threshold(snapshot_every > 0 ? static_cast<uint64_t>(snapshot_every) : 0);
  node.set_prevote(prevote);
  node.set_unsafe_local_reads(unsafe_local_reads);
  if (unsafe_local_reads) std::cout << "WARNING: --unsafe-local-reads, reads may be stale\n";

  // Load the saved state before the port opens, so no inbound RPC can touch
  // the log before it has been read back from disk.
  std::string start_error;
  if (!node.start(&start_error)) {
    std::cerr << "cannot start: " << start_error << "\n";
    return 1;
  }

  if (!transport.start([&node](const Message& request, const std::string& peer) {
        return node.handle_message(request, peer);
      })) {
    std::cerr << "failed to bind raft port " << self->port
              << " (already in use, or blocked by the firewall)\n";
    return 1;
  }

  Telemetry telemetry(self->port + 1000, [&node] { return node.status_json(); });
  if (!telemetry.start()) {
    std::cerr << "failed to bind telemetry port " << self->port + 1000 << "\n";
    return 1;
  }

  std::cout << "node " << id << " listening on " << self->address() << " (telemetry "
            << self->port + 1000 << ")" << (debug_level ? "  [console debug on]" : "") << "\n";
  if (!log_path.empty()) {
    std::cout << "raft log: " << log_path << "   (tail -f " << log_path << ")\n";
  }
  std::cout << "timings: " << timing.summary() << "  (profile " << profile
            << ") — every node must match\n";

  if (shell) {
    run_shell(&node, &kv, cluster);
  }
  while (!g_stop && !shell) {
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
  }

  node.stop();
  telemetry.stop();
  transport.stop();
  entrylog::close();
  std::cout << "node " << id << " stopped\n";
  return 0;
}
