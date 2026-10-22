#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <map>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "logging.h"
#include "state_machine.h"
#include "storage.h"
#include "timing.h"
#include "transport.h"

namespace raft {

enum class Role { Follower, Candidate, Leader };

const char* role_name(Role role);

// How far each follower has been replicated, as tracked by the leader.
struct PeerProgress {
  int peer_id = 0;
  uint64_t next_index = 0;
  uint64_t match_index = 0;
};

struct NodeStatus {
  int node_id = 0;
  Role role = Role::Follower;
  uint64_t term = 0;
  uint64_t commit_index = 0;
  uint64_t last_applied = 0;
  uint64_t log_size = 0;
  uint64_t last_log_term = 0;
  uint64_t snapshot_index = 0;
  uint64_t log_entries = 0;  // entries held in memory, i.e. after the snapshot
  uint64_t snapshots_taken = 0;
  uint64_t snapshots_sent = 0;
  uint64_t snapshots_installed = 0;
  uint64_t elections_started = 0;
  uint64_t prevotes_started = 0;
  int64_t voted_for = -1;
  int64_t leader_id = -1;
  bool alive = false;
  size_t keys = 0;
  uint64_t state_digest = 0;  // hash of the key-value contents at last_applied
  std::string shards;         // slots this group owns, when sharding is on
  uint64_t uptime_ms = 0;
  std::string last_command;
  std::vector<PeerProgress> peers;
};

struct ClientResult {
  bool ok = false;
  bool redirect = false;
  std::string leader_address;
  std::string value;
  std::string error;
};

// RPC message type tags on the wire.
constexpr const char* kMsgRequestVote = "RV";
constexpr const char* kMsgAppendEntries = "AE";
constexpr const char* kMsgInstallSnapshot = "IS";
constexpr const char* kMsgPreVote = "PV";
constexpr const char* kMsgClient = "CLIENT";
constexpr const char* kMsgStatus = "STATUS";

class RaftNode {
 public:
  RaftNode(int id, std::vector<PeerInfo> cluster, Storage* storage, StateMachine* state_machine,
           Transport* transport, Timing timing = Timing{});
  ~RaftNode();

  // Loads the snapshot and log from disk and starts the background threads.
  // Returns false, with the reason in `error`, if the saved state is unusable.
  bool start(std::string* error = nullptr);
  void stop();

  // Compact the log once this many entries have been applied since the last
  // snapshot. 0 never compacts. Set before start().
  void set_snapshot_threshold(uint64_t entries) { snapshot_threshold_ = entries; }

  // Ask "would you vote for me?" before starting a real election, so a node
  // that was cut off cannot disrupt a healthy leader when it returns. On by
  // default. Set before start().
  void set_prevote(bool enabled) { prevote_ = enabled; }

  // TEST ONLY - deliberately unsafe. A leader answers GET from its own state
  // machine without going through the log, so a deposed leader that has not
  // noticed yet serves stale reads. Exists so the linearizability checker can
  // be shown to catch a real bug.
  void set_unsafe_local_reads(bool enabled) { unsafe_local_reads_ = enabled; }

  // Entry point for every inbound message; safe to call from many threads.
  // `peer` is the caller's ip:port, used only for debug output.
  Message handle_message(const Message& request, const std::string& peer = "");

  // Submits a KV command through the log. Returns a redirect if this node is
  // not the leader, and fails immediately if the cluster has no majority.
  // timeout_ms = 0 uses the configured client timeout.
  ClientResult submit(const std::string& command, int timeout_ms = 0);

  const Timing& timing() const { return timing_; }

  NodeStatus status() const;
  std::string status_json() const;

  // 0 = off, 1 = on, 2 = verbose (includes heartbeats)
  void set_debug(int level);

  void set_alive(bool alive) { alive_ = alive; }
  bool alive() const { return alive_.load(); }

 private:
  Message handle_request_vote(const Message& request, const std::string& peer);
  Message handle_append_entries(const Message& request, const std::string& peer);
  Message handle_install_snapshot(const Message& request, const std::string& peer);
  Message handle_pre_vote(const Message& request, const std::string& peer);
  Message handle_client(const Message& request, const std::string& peer);
  void dbg(const std::string& message, debug::Level level = debug::kOn) const;

  void ticker_loop();
  void replicator_loop(int peer_id);
  void apply_loop();

  void start_pre_vote();
  void start_election();
  void become_follower(uint64_t term, const char* reason);
  void become_leader();
  void step_down_if_stale(uint64_t term);
  void maybe_advance_commit();
  void record_commits(uint64_t previous_commit);
  void persist();
  void take_snapshot();

  // log_ holds entries snapshot_index_+1 .. last_log_index(); everything up to
  // snapshot_index_ lives only in the snapshot.
  uint64_t last_log_index() const { return log_.empty() ? snapshot_index_ : log_.back().index; }
  uint64_t term_at(uint64_t index) const;
  bool has_index(uint64_t index) const {
    return index > snapshot_index_ && index <= last_log_index();
  }
  const LogEntry& entry_at(uint64_t index) const { return log_[index - snapshot_index_ - 1]; }
  int majority() const { return static_cast<int>(cluster_.size()) / 2 + 1; }
  int reachable_nodes() const;
  bool has_quorum() const { return reachable_nodes() >= majority(); }
  std::string leader_address_locked() const;
  std::chrono::milliseconds random_election_timeout();

  const int id_;
  const std::vector<PeerInfo> cluster_;
  const Timing timing_;
  Storage* const storage_;
  StateMachine* const state_machine_;
  Transport* const transport_;

  mutable std::mutex mutex_;
  std::condition_variable replicate_cv_;
  std::condition_variable apply_cv_;

  uint64_t current_term_ = 0;
  int64_t voted_for_ = -1;
  std::vector<LogEntry> log_;
  uint64_t snapshot_index_ = 0;
  uint64_t snapshot_term_ = 0;
  std::string snapshot_data_;  // latest snapshot, kept to send to lagging peers
  uint64_t snapshot_threshold_ = 0;
  uint64_t snapshots_taken_ = 0;
  uint64_t snapshots_sent_ = 0;
  uint64_t snapshots_installed_ = 0;
  bool prevote_ = true;
  bool unsafe_local_reads_ = false;
  uint64_t prevote_round_ = 0;  // bumped per round so late replies are ignored
  uint64_t elections_started_ = 0;
  uint64_t prevotes_started_ = 0;

  Role role_ = Role::Follower;
  int64_t leader_id_ = -1;
  uint64_t commit_index_ = 0;
  uint64_t last_applied_ = 0;
  std::map<int, uint64_t> next_index_;
  std::map<int, uint64_t> match_index_;
  // Last time each peer answered anything, used to tell whether this leader
  // still has a majority behind it.
  std::map<int, std::chrono::steady_clock::time_point> last_contact_;
  // Result of each recently applied entry, with the term it was applied in so a
  // waiting client can tell its own entry from one that replaced it.
  std::map<uint64_t, std::pair<uint64_t, std::string>> applied_results_;
  std::string last_command_;
  std::chrono::steady_clock::time_point started_at_;

  std::chrono::steady_clock::time_point last_heard_;
  std::chrono::milliseconds election_timeout_{300};

  std::atomic<bool> alive_{true};
  std::atomic<bool> running_{false};
  std::thread ticker_thread_;
  std::thread apply_thread_;
  std::vector<std::thread> replicator_threads_;

  std::mt19937 rng_;
};

}  // namespace raft
