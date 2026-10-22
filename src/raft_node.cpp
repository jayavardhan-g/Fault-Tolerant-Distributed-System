#include "raft_node.h"

#include <algorithm>
#include <cstdlib>
#include <memory>
#include <sstream>

namespace raft {
namespace {

using Clock = std::chrono::steady_clock;

constexpr size_t kMaxBatch = 64;
constexpr size_t kResultHistory = 4096;

std::string pack_entries(const std::vector<LogEntry>& entries) {
  std::string out;
  for (size_t i = 0; i < entries.size(); ++i) {
    if (i > 0) out.push_back(kEntrySeparator);
    out += std::to_string(entries[i].term);
    out.push_back(kPartSeparator);
    out += std::to_string(entries[i].index);
    out.push_back(kPartSeparator);
    out += entries[i].command;
  }
  return out;
}

std::vector<LogEntry> unpack_entries(const std::string& blob) {
  std::vector<LogEntry> entries;
  for (const std::string& chunk : split(blob, kEntrySeparator)) {
    std::vector<std::string> parts = split(chunk, kPartSeparator);
    if (parts.size() < 3) continue;
    LogEntry entry;
    entry.term = std::strtoull(parts[0].c_str(), nullptr, 10);
    entry.index = std::strtoull(parts[1].c_str(), nullptr, 10);
    entry.command = parts[2];
    entries.push_back(std::move(entry));
  }
  return entries;
}

// Snapshots are binary, but message fields may not contain the separator
// characters, so they travel hex-encoded.
std::string to_hex(const std::string& bytes) {
  static const char* digits = "0123456789abcdef";
  std::string out;
  out.reserve(bytes.size() * 2);
  for (unsigned char c : bytes) {
    out.push_back(digits[c >> 4]);
    out.push_back(digits[c & 15]);
  }
  return out;
}

bool from_hex(const std::string& text, std::string& out) {
  if (text.size() % 2 != 0) return false;
  auto nibble = [](char c) -> int {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    return -1;
  };
  out.clear();
  out.reserve(text.size() / 2);
  for (size_t i = 0; i < text.size(); i += 2) {
    const int hi = nibble(text[i]), lo = nibble(text[i + 1]);
    if (hi < 0 || lo < 0) return false;
    out.push_back(static_cast<char>(hi * 16 + lo));
  }
  return true;
}

// FNV-1a, so two replicas can be compared without shipping their whole state.
uint64_t fnv1a(const std::string& bytes) {
  uint64_t hash = 1469598103934665603ULL;
  for (unsigned char c : bytes) {
    hash ^= c;
    hash *= 1099511628211ULL;
  }
  return hash;
}

std::string json_escape(const std::string& text) {
  std::string out;
  for (char c : text) {
    if (c == '"' || c == '\\') out.push_back('\\');
    out.push_back(c);
  }
  return out;
}

}  // namespace

void RaftNode::dbg(const std::string& message, debug::Level level) const {
  debug::emit(id_, level, message);
}

// Writes one line to the log file for every entry that just became committed.
void RaftNode::record_commits(uint64_t previous_commit) {
  if (!entrylog::enabled()) return;
  for (uint64_t i = previous_commit + 1; i <= commit_index_ && has_index(i); ++i) {
    entrylog::committed(i, term_at(i), entry_at(i).command);
  }
}

// Counts this node plus every peer that answered within the quorum window.
int RaftNode::reachable_nodes() const {
  int alive = 1;
  const auto now = Clock::now();
  for (const auto& [peer_id, when] : last_contact_) {
    if (now - when <= std::chrono::milliseconds(timing_.quorum_window_ms)) ++alive;
  }
  return alive;
}

const char* role_name(Role role) {
  switch (role) {
    case Role::Leader:
      return "LEADER";
    case Role::Candidate:
      return "CANDIDATE";
    default:
      return "FOLLOWER";
  }
}

RaftNode::RaftNode(int id, std::vector<PeerInfo> cluster, Storage* storage,
                   StateMachine* state_machine, Transport* transport, Timing timing)
    : id_(id),
      cluster_(std::move(cluster)),
      timing_(timing),
      storage_(storage),
      state_machine_(state_machine),
      transport_(transport),
      rng_(std::random_device{}() ^ static_cast<unsigned>(id)) {
  last_heard_ = Clock::now();
  started_at_ = last_heard_;
}

RaftNode::~RaftNode() { stop(); }

bool RaftNode::start(std::string* error) {
  {
    std::lock_guard<std::mutex> guard(mutex_);
    Snapshot snapshot;
    if (storage_->load_snapshot(snapshot)) {
      if (!state_machine_->restore(snapshot.data)) {
        if (error != nullptr) *error = "snapshot file is corrupt";
        return false;
      }
      snapshot_index_ = snapshot.index;
      snapshot_term_ = snapshot.term;
      snapshot_data_ = std::move(snapshot.data);
      commit_index_ = last_applied_ = snapshot_index_;
    }

    PersistentState state;
    if (storage_->load(state)) {
      if (state.snapshot_index > snapshot_index_) {
        if (error != nullptr) {
          *error = "log starts after index " + std::to_string(state.snapshot_index) +
                   " but the snapshot file is missing or older";
        }
        return false;
      }
      current_term_ = state.current_term;
      voted_for_ = state.voted_for;
      // A crash between saving a snapshot and trimming the log leaves entries
      // the snapshot already covers; drop them.
      for (LogEntry& entry : state.log) {
        if (entry.index > snapshot_index_) log_.push_back(std::move(entry));
      }
    }
    role_ = Role::Follower;
    last_heard_ = Clock::now();
    election_timeout_ = random_election_timeout();
  }

  running_ = true;
  ticker_thread_ = std::thread([this] { ticker_loop(); });
  apply_thread_ = std::thread([this] { apply_loop(); });
  for (const PeerInfo& peer : cluster_) {
    if (peer.id == id_) continue;
    replicator_threads_.emplace_back([this, peer] { replicator_loop(peer.id); });
  }
  return true;
}

void RaftNode::stop() {
  if (!running_.exchange(false)) return;
  replicate_cv_.notify_all();
  apply_cv_.notify_all();
  if (ticker_thread_.joinable()) ticker_thread_.join();
  if (apply_thread_.joinable()) apply_thread_.join();
  for (std::thread& t : replicator_threads_) {
    if (t.joinable()) t.join();
  }
  replicator_threads_.clear();
}

uint64_t RaftNode::term_at(uint64_t index) const {
  if (index == snapshot_index_) return snapshot_term_;
  if (index < snapshot_index_ || index > last_log_index()) return 0;
  return entry_at(index).term;
}

std::chrono::milliseconds RaftNode::random_election_timeout() {
  std::uniform_int_distribution<int> dist(timing_.election_min_ms, timing_.election_max_ms);
  return std::chrono::milliseconds(dist(rng_));
}

void RaftNode::persist() {
  PersistentState state;
  state.current_term = current_term_;
  state.voted_for = voted_for_;
  state.snapshot_index = snapshot_index_;
  state.snapshot_term = snapshot_term_;
  state.log = log_;
  storage_->save(state);
}

// Folds every applied entry into a snapshot and drops it from the log. The
// snapshot is on disk before the log that depended on those entries shrinks.
void RaftNode::take_snapshot() {
  Snapshot snapshot;
  snapshot.index = last_applied_;
  snapshot.term = term_at(last_applied_);
  snapshot.data = state_machine_->serialize();
  if (!storage_->save_snapshot(snapshot)) return;

  log_.erase(log_.begin(), log_.begin() + static_cast<std::ptrdiff_t>(snapshot.index - snapshot_index_));
  snapshot_index_ = snapshot.index;
  snapshot_term_ = snapshot.term;
  snapshot_data_ = std::move(snapshot.data);
  ++snapshots_taken_;
  persist();
  entrylog::write("SNAPSHOT", snapshot_index_, snapshot_term_,
                  "log compacted up to here, " + std::to_string(log_.size()) + " entries kept");
  if (debug::at(debug::kOn)) {
    dbg("SNAPSHOT i" + std::to_string(snapshot_index_) + " t" + std::to_string(snapshot_term_) +
        " " + std::to_string(snapshot_data_.size()) + "B, log keeps " +
        std::to_string(log_.size()));
  }
}

std::string RaftNode::leader_address_locked() const {
  if (leader_id_ < 0) return "";
  for (const PeerInfo& peer : cluster_) {
    if (peer.id == leader_id_) return peer.address();
  }
  return "";
}

void RaftNode::become_follower(uint64_t term, const char* reason) {
  if (debug::at(debug::kOn) && (role_ != Role::Follower || term != current_term_)) {
    dbg("STEPDOWN " + std::string(role_name(role_)) + "->F t" + std::to_string(current_term_) +
        "->" + std::to_string(term) + " " + reason);
  }
  current_term_ = term;
  voted_for_ = -1;
  role_ = Role::Follower;
  leader_id_ = -1;
  last_heard_ = Clock::now();
  election_timeout_ = random_election_timeout();
}

void RaftNode::become_leader() {
  role_ = Role::Leader;
  leader_id_ = id_;
  next_index_.clear();
  match_index_.clear();
  last_contact_.clear();
  for (const PeerInfo& peer : cluster_) {
    if (peer.id == id_) continue;
    next_index_[peer.id] = last_log_index() + 1;
    match_index_[peer.id] = 0;
    last_contact_[peer.id] = Clock::now();  // grace period before the quorum check
  }

  if (debug::at(debug::kOn)) {
    dbg("LEADER t" + std::to_string(current_term_) + " log=" + std::to_string(last_log_index()));
  }

  // A no-op entry from the new term lets the current-term commit rule finish
  // committing anything inherited from previous terms.
  log_.push_back(LogEntry{current_term_, last_log_index() + 1, "NOOP -"});
  entrylog::appended(last_log_index(), current_term_, "NOOP -");
  persist();
  maybe_advance_commit();
  replicate_cv_.notify_all();
}

void RaftNode::maybe_advance_commit() {
  if (role_ != Role::Leader) return;
  for (uint64_t n = last_log_index(); n > commit_index_; --n) {
    if (term_at(n) != current_term_) break;
    int replicas = 1;
    for (const auto& [peer_id, matched] : match_index_) {
      if (matched >= n) ++replicas;
    }
    if (replicas >= majority()) {
      if (debug::at(debug::kOn)) {
        dbg("COMMIT " + std::to_string(commit_index_) + "->" + std::to_string(n) + " t" +
            std::to_string(current_term_) + " on " + std::to_string(replicas) + "/" +
            std::to_string(cluster_.size()));
      }
      const uint64_t previous = commit_index_;
      commit_index_ = n;
      record_commits(previous);
      apply_cv_.notify_all();
      return;
    }
  }
}

// Phase one of an election under pre-vote: ask every peer whether it would
// vote for us at term+1, without touching our own term. Only if a majority says
// yes do we run a real election. A node cut off from the cluster therefore
// never raises its term, and cannot force a healthy leader to step down when
// it reconnects.
void RaftNode::start_pre_vote() {
  if (majority() <= 1) {
    start_election();
    return;
  }
  const uint64_t round = ++prevote_round_;
  ++prevotes_started_;
  leader_id_ = -1;
  last_heard_ = Clock::now();
  election_timeout_ = random_election_timeout();

  const uint64_t term = current_term_;
  Message request{kMsgPreVote,
                  {std::to_string(term + 1), std::to_string(id_), std::to_string(last_log_index()),
                   std::to_string(term_at(last_log_index()))}};
  if (debug::at(debug::kOn)) {
    dbg("PREVOTE t" + std::to_string(term + 1) + " round " + std::to_string(round));
  }

  auto grants = std::make_shared<std::atomic<int>>(1);
  for (const PeerInfo& peer : cluster_) {
    if (peer.id == id_) continue;
    const int peer_id = peer.id;
    std::thread([this, peer_id, request, term, round, grants] {
      Message reply;
      if (!transport_->send(peer_id, request, reply, timing_.rpc_timeout_ms)) return;
      if (reply.type != "PVR") return;

      std::lock_guard<std::mutex> guard(mutex_);
      const uint64_t reply_term = reply.unum(0);
      const bool granted = reply.num(1) == 1;
      if (debug::at(debug::kOn)) {
        dbg("RECV PVR<-n" + std::to_string(peer_id) + " t" + std::to_string(reply_term) +
            (granted ? " granted" : " denied"));
      }
      if (reply_term > current_term_) {
        become_follower(reply_term, "pre-vote peer has newer term");
        persist();
        return;
      }
      // Abandon the round if it was superseded, or a leader turned up meanwhile.
      if (round != prevote_round_ || role_ != Role::Follower || current_term_ != term ||
          leader_id_ >= 0 || !granted) {
        return;
      }
      if (++(*grants) == majority()) start_election();
    }).detach();
  }
}

void RaftNode::start_election() {
  if (debug::at(debug::kOn)) {
    const auto silent_for =
        std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - last_heard_);
    dbg("ELECT t" + std::to_string(current_term_ + 1) + " silent=" +
        std::to_string(silent_for.count()) + "ms>" + std::to_string(election_timeout_.count()) +
        "ms");
  }

  ++elections_started_;
  role_ = Role::Candidate;
  ++current_term_;
  voted_for_ = id_;
  leader_id_ = -1;
  last_heard_ = Clock::now();
  election_timeout_ = random_election_timeout();
  persist();

  const uint64_t term = current_term_;
  Message request;
  request.type = kMsgRequestVote;
  request.fields = {std::to_string(term), std::to_string(id_), std::to_string(last_log_index()),
                    std::to_string(term_at(last_log_index()))};

  auto votes = std::make_shared<std::atomic<int>>(1);

  // A single-node cluster is its own majority, so it wins right here — there
  // are no peers to ask.
  if (majority() <= 1) {
    become_leader();
    return;
  }

  for (const PeerInfo& peer : cluster_) {
    if (peer.id == id_) continue;
    int peer_id = peer.id;
    if (debug::at(debug::kOn)) {
      dbg("SEND RV->n" + std::to_string(peer_id) + " t" + std::to_string(term) + " log=" +
          request.at(3) + "/" + request.at(2));
    }

    std::thread([this, peer_id, request, term, votes] {
      Message reply;
      if (!transport_->send(peer_id, request, reply, timing_.rpc_timeout_ms)) {
        if (debug::at(debug::kOn)) dbg("RV n" + std::to_string(peer_id) + " no-reply");
        return;
      }
      if (reply.type != "RVR") return;

      std::lock_guard<std::mutex> guard(mutex_);
      uint64_t reply_term = reply.unum(0);
      const bool granted = reply.num(1) == 1;
      last_contact_[peer_id] = Clock::now();
      if (debug::at(debug::kOn)) {
        dbg("RECV RVR<-n" + std::to_string(peer_id) + " t" + std::to_string(reply_term) +
            (granted ? " granted" : " denied"));
      }

      if (reply_term > current_term_) {
        become_follower(reply_term, "voter has newer term");
        persist();
        return;
      }
      if (role_ != Role::Candidate || current_term_ != term) return;
      if (!granted) return;

      const int total = ++(*votes);
      if (debug::at(debug::kOn)) {
        dbg("VOTES " + std::to_string(total) + "/" + std::to_string(cluster_.size()) + " need " +
            std::to_string(majority()));
      }
      if (total >= majority()) become_leader();
    }).detach();
  }
}

void RaftNode::ticker_loop() {
  while (running_) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    std::lock_guard<std::mutex> guard(mutex_);
    if (!alive_) {
      last_heard_ = Clock::now();
      continue;
    }
    // A leader that can no longer see a majority must stop acting as leader:
    // it cannot commit anything, so holding the title only makes clients wait.
    if (role_ == Role::Leader) {
      if (!has_quorum()) {
        const int alive = reachable_nodes();
        if (debug::at(debug::kOn)) {
          dbg("QUORUM LOST " + std::to_string(alive) + "/" + std::to_string(cluster_.size()) +
              " need " + std::to_string(majority()));
        }
        become_follower(current_term_, "lost contact with a majority");
        apply_cv_.notify_all();  // wake any client waiting on a commit
        persist();
      }
      continue;
    }
    if (Clock::now() - last_heard_ >= election_timeout_) {
      // A stalled candidate also goes back through pre-vote: it may have been
      // cut off mid-election, and must not keep raising its term out there.
      if (prevote_) {
        role_ = Role::Follower;
        start_pre_vote();
      } else {
        start_election();
      }
    }
  }
}

// Only affects the console. The log file always records the Raft log itself.
void RaftNode::set_debug(int level) {
  debug::set_console_level(static_cast<debug::Level>(level));
}

void RaftNode::replicator_loop(int peer_id) {
  bool send_now = false;
  int failures = 0;  // consecutive unanswered RPCs, used to quieten debug output
  while (running_) {
    std::unique_lock<std::mutex> lock(mutex_);
    if (!send_now) {
      replicate_cv_.wait_for(lock, std::chrono::milliseconds(timing_.heartbeat_ms));
    }
    send_now = false;
    if (!running_) break;
    if (role_ != Role::Leader || !alive_) continue;

    const uint64_t term = current_term_;
    uint64_t next = std::max<uint64_t>(1, next_index_[peer_id]);

    // The entries this peer needs next were compacted away: send the snapshot.
    if (next <= snapshot_index_) {
      const uint64_t snap_index = snapshot_index_;
      const uint64_t snap_term = snapshot_term_;
      const std::string data = snapshot_data_;
      lock.unlock();

      Message request{kMsgInstallSnapshot,
                      {std::to_string(term), std::to_string(id_), std::to_string(snap_index),
                       std::to_string(snap_term), to_hex(data)}};
      if (debug::at(debug::kOn)) {
        dbg("SEND IS->n" + std::to_string(peer_id) + " t" + std::to_string(term) + " snap=" +
            std::to_string(snap_term) + "/" + std::to_string(snap_index) + " " +
            std::to_string(data.size()) + "B");
      }
      Message reply;
      if (!transport_->send(peer_id, request, reply, 2 * timing_.rpc_timeout_ms)) {
        ++failures;
        continue;
      }
      failures = 0;
      if (reply.type != "ISR") continue;

      lock.lock();
      last_contact_[peer_id] = Clock::now();
      if (reply.unum(0) > current_term_) {
        become_follower(reply.unum(0), "a follower replied with a newer term");
        persist();
        continue;
      }
      if (role_ != Role::Leader || current_term_ != term || reply.num(1) != 1) continue;
      ++snapshots_sent_;
      match_index_[peer_id] = std::max(match_index_[peer_id], snap_index);
      next_index_[peer_id] = std::max(next_index_[peer_id], snap_index + 1);
      if (debug::at(debug::kOn)) {
        dbg("ACK IS n" + std::to_string(peer_id) + " match=" +
            std::to_string(match_index_[peer_id]));
      }
      maybe_advance_commit();
      send_now = next_index_[peer_id] <= last_log_index();
      continue;
    }
    const uint64_t prev_index = next - 1;

    std::vector<LogEntry> batch;
    for (uint64_t i = next; i <= last_log_index() && batch.size() < kMaxBatch; ++i) {
      batch.push_back(entry_at(i));
    }

    Message request;
    request.type = kMsgAppendEntries;
    request.fields = {std::to_string(term),
                      std::to_string(id_),
                      std::to_string(prev_index),
                      std::to_string(term_at(prev_index)),
                      std::to_string(commit_index_),
                      pack_entries(batch)};
    const uint64_t leader_commit = commit_index_;
    lock.unlock();

    // Heartbeats, and retries to a peer that is already known to be down, only
    // show up at verbose level — otherwise they drown out everything else.
    const debug::Level detail =
        (batch.empty() || failures > 0) ? debug::kVerbose : debug::kOn;
    if (debug::at(detail)) {
      dbg("SEND AE->n" + std::to_string(peer_id) + " t" + std::to_string(term) + " prev=" +
              std::to_string(prev_index) + "/" + std::to_string(request.unum(3)) + " e=" +
              std::to_string(batch.size()) + " lc=" + std::to_string(leader_commit),
          detail);
    }

    Message reply;
    if (!transport_->send(peer_id, request, reply, timing_.rpc_timeout_ms)) {
      ++failures;
      // Report the first failure, then only every few seconds while it lasts.
      if (debug::at(debug::kOn) && (failures == 1 || failures % 50 == 0)) {
        dbg("DOWN n" + std::to_string(peer_id) + " no-reply x" + std::to_string(failures));
      }
      continue;
    }
    if (failures > 0) {
      if (debug::at(debug::kOn)) {
        dbg("UP n" + std::to_string(peer_id) + " answering again after " +
            std::to_string(failures) + " misses");
      }
      failures = 0;
    }
    if (reply.type != "AER") continue;

    lock.lock();
    last_contact_[peer_id] = Clock::now();
    uint64_t reply_term = reply.unum(0);
    if (reply_term > current_term_) {
      become_follower(reply_term, "a follower replied with a newer term");
      persist();
      continue;
    }
    if (role_ != Role::Leader || current_term_ != term) continue;

    if (reply.num(1) == 1) {
      uint64_t matched = prev_index + batch.size();
      match_index_[peer_id] = std::max(match_index_[peer_id], matched);
      next_index_[peer_id] = matched + 1;
      if (debug::at(detail)) {
        dbg("ACK n" + std::to_string(peer_id) + " match=" +
                std::to_string(match_index_[peer_id]) + " next=" +
                std::to_string(next_index_[peer_id]),
            detail);
      }
      maybe_advance_commit();
      send_now = next_index_[peer_id] <= last_log_index();
    } else {
      uint64_t conflict_index = reply.unum(2);
      next_index_[peer_id] = std::max<uint64_t>(1, conflict_index);
      if (debug::at(debug::kOn)) {
        dbg("NAK n" + std::to_string(peer_id) + " mismatch, next " +
            std::to_string(prev_index + 1) + "->" + std::to_string(next_index_[peer_id]));
      }
      send_now = true;
    }
  }
}

void RaftNode::apply_loop() {
  while (running_) {
    std::unique_lock<std::mutex> lock(mutex_);
    apply_cv_.wait_for(lock, std::chrono::milliseconds(20),
                       [this] { return !running_ || last_applied_ < commit_index_; });
    if (!running_) break;

    // Applied with the lock held: an InstallSnapshot replaces the state machine
    // under the same lock, so the two can never interleave.
    while (last_applied_ < commit_index_ && has_index(last_applied_ + 1)) {
      const uint64_t index = last_applied_ + 1;
      const LogEntry& entry = entry_at(index);
      std::string result = state_machine_->apply(entry.command);

      if (debug::at(debug::kOn)) {
        dbg("APPLY i" + std::to_string(index) + " " + entry.command + " = " + result);
      }
      last_applied_ = index;
      last_command_ = entry.command;
      applied_results_[index] = {entry.term, std::move(result)};
      if (applied_results_.size() > kResultHistory) {
        applied_results_.erase(applied_results_.begin());
      }
    }
    if (snapshot_threshold_ > 0 && last_applied_ - snapshot_index_ >= snapshot_threshold_) {
      take_snapshot();
    }
    apply_cv_.notify_all();
  }
}

ClientResult RaftNode::submit(const std::string& command, int timeout_ms) {
  if (timeout_ms <= 0) timeout_ms = timing_.client_timeout_ms;
  ClientResult result;
  std::unique_lock<std::mutex> lock(mutex_);

  if (!alive_) {
    result.error = "this node is killed";
    return result;
  }
  // Control characters are the wire format's separators; letting one into the
  // log would corrupt every message that later carries this entry.
  for (unsigned char c : command) {
    if (c < 0x20 || c == 0x7f) {
      result.error = "commands may not contain control characters";
      return result;
    }
  }
  if (role_ != Role::Leader) {
    result.redirect = true;
    result.leader_address = leader_address_locked();
    if (result.leader_address.empty()) {
      result.error = "no leader elected (cluster needs " + std::to_string(majority()) + " of " +
                     std::to_string(cluster_.size()) + " nodes running)";
    }
    return result;
  }

  if (unsafe_local_reads_ && command.compare(0, 4, "GET ") == 0) {
    result.ok = true;
    result.value = state_machine_->apply(command);
    return result;
  }

  // Without a majority this write could never commit, so refuse now instead of
  // appending an entry and making the client wait for a timeout.
  if (!has_quorum()) {
    const int alive = reachable_nodes();
    if (debug::at(debug::kOn)) {
      dbg("REJECT {" + command + "} no quorum " + std::to_string(alive) + "/" +
          std::to_string(cluster_.size()));
    }
    result.error = "no quorum: " + std::to_string(alive) + " of " +
                   std::to_string(cluster_.size()) + " nodes reachable, need " +
                   std::to_string(majority());
    return result;
  }

  const uint64_t index = last_log_index() + 1;
  const uint64_t term = current_term_;
  log_.push_back(LogEntry{term, index, command});
  entrylog::appended(index, term, command);
  if (debug::at(debug::kOn)) {
    dbg("APPEND i" + std::to_string(index) + " t" + std::to_string(term) + " {" + command + "}");
  }
  persist();
  replicate_cv_.notify_all();
  maybe_advance_commit();

  const auto deadline = Clock::now() + std::chrono::milliseconds(timeout_ms);
  while (last_applied_ < index) {
    // Stepping down (including on quorum loss) wakes this wait, so a client
    // never blocks longer than the quorum check takes to notice.
    if (role_ != Role::Leader) {
      result.error = "lost leadership before this write committed (outcome unknown)";
      return result;
    }
    if (apply_cv_.wait_until(lock, deadline) == std::cv_status::timeout &&
        last_applied_ < index) {
      result.error = "timed out after " + std::to_string(timeout_ms) +
                     "ms waiting for a majority to store this entry";
      return result;
    }
  }

  auto it = applied_results_.find(index);
  if (it == applied_results_.end()) {
    result.error = "result no longer available (outcome unknown)";
    return result;
  }
  if (it->second.first != term) {
    result.error = "this write was replaced by a newer leader";
    return result;
  }
  result.ok = true;
  result.value = it->second.second;
  return result;
}

Message RaftNode::handle_request_vote(const Message& request, const std::string& peer) {
  const uint64_t term = request.unum(0);
  const int64_t candidate = request.num(1);
  const uint64_t cand_last_index = request.unum(2);
  const uint64_t cand_last_term = request.unum(3);

  std::lock_guard<std::mutex> guard(mutex_);
  const bool verbose = debug::at(debug::kOn);
  if (verbose) {
    dbg("RECV RV<-n" + std::to_string(candidate) + " (" + peer + ") t" + std::to_string(term) +
        " log=" + std::to_string(cand_last_term) + "/" + std::to_string(cand_last_index));
  }

  bool dirty = false;
  if (term > current_term_) {
    become_follower(term, "candidate has newer term");
    dirty = true;
  }

  const uint64_t my_last_index = last_log_index();
  const uint64_t my_last_term = term_at(my_last_index);
  const std::string mine =
      std::to_string(my_last_term) + "/" + std::to_string(my_last_index);
  const std::string theirs =
      std::to_string(cand_last_term) + "/" + std::to_string(cand_last_index);

  // Each refusal below maps to one rule from the Raft paper; the debug line
  // names which one decided the outcome.
  bool granted = false;
  std::string reason;
  if (term < current_term_) {
    reason = "stale-term " + std::to_string(term) + "<" + std::to_string(current_term_);
  } else if (voted_for_ != -1 && voted_for_ != candidate) {
    reason = "already-voted n" + std::to_string(voted_for_) + " in t" +
             std::to_string(current_term_);
  } else {
    const bool up_to_date = cand_last_term > my_last_term ||
                            (cand_last_term == my_last_term && cand_last_index >= my_last_index);
    if (!up_to_date) {
      reason = "log-behind " + theirs + "<" + mine;
    } else {
      voted_for_ = candidate;
      granted = true;
      dirty = true;
      last_heard_ = Clock::now();
      election_timeout_ = random_election_timeout();
      reason = "log-ok " + theirs + ">=" + mine + ", no prior vote";
    }
  }

  if (verbose) {
    dbg(std::string("VOTE n") + std::to_string(candidate) + " t" + std::to_string(current_term_) +
        (granted ? " YES " : " NO ") + reason);
  }

  if (dirty) persist();
  return Message{"RVR", {std::to_string(current_term_), granted ? "1" : "0"}};
}

Message RaftNode::handle_append_entries(const Message& request, const std::string& peer) {
  const uint64_t term = request.unum(0);
  const int64_t leader = request.num(1);
  const uint64_t prev_index = request.unum(2);
  const uint64_t prev_term = request.unum(3);
  const uint64_t leader_commit = request.unum(4);
  std::vector<LogEntry> entries = unpack_entries(request.at(5));

  std::lock_guard<std::mutex> guard(mutex_);
  const debug::Level detail = entries.empty() ? debug::kVerbose : debug::kOn;
  const bool verbose = debug::at(detail);
  if (verbose) {
    dbg("RECV AE<-n" + std::to_string(leader) + " (" + peer + ") t" + std::to_string(term) +
            " prev=" + std::to_string(prev_index) + "/" + std::to_string(prev_term) +
            " e=" + std::to_string(entries.size()) + " lc=" + std::to_string(leader_commit),
        detail);
  }

  if (term < current_term_) {
    if (verbose) {
      dbg("AE NO stale-leader t" + std::to_string(term) + "<" + std::to_string(current_term_),
          detail);
    }
    return Message{"AER", {std::to_string(current_term_), "0", "0"}};
  }

  bool dirty = false;
  if (term > current_term_) {
    become_follower(term, "leader has newer term");
    dirty = true;
  }
  if (role_ == Role::Candidate && debug::at(debug::kOn)) {
    dbg("CANCEL election, n" + std::to_string(leader) + " leads t" + std::to_string(term));
  }
  role_ = Role::Follower;
  leader_id_ = leader;
  last_heard_ = Clock::now();
  election_timeout_ = random_election_timeout();

  // Anything at or below our snapshot is committed, so it already matches the
  // leader; drop that part and check consistency from the snapshot onwards.
  uint64_t check_index = prev_index;
  uint64_t check_term = prev_term;
  if (prev_index < snapshot_index_) {
    const auto first_new = std::find_if(entries.begin(), entries.end(), [this](const LogEntry& e) {
      return e.index > snapshot_index_;
    });
    entries.erase(entries.begin(), first_new);
    check_index = snapshot_index_;
    check_term = snapshot_term_;
  }

  // Consistency check with fast backup: tell the leader the first index of the
  // conflicting term so it can skip a whole term in one round trip.
  if (check_index > last_log_index()) {
    const uint64_t conflict = last_log_index() + 1;
    if (verbose) {
      dbg("AE NO gap prev=" + std::to_string(prev_index) + " mine=" +
              std::to_string(last_log_index()) + " -> conflict=" + std::to_string(conflict),
          detail);
    }
    if (dirty) persist();
    return Message{"AER", {std::to_string(current_term_), "0", std::to_string(conflict)}};
  }
  if (check_index >= 1 && term_at(check_index) != check_term) {
    const uint64_t bad_term = term_at(check_index);
    uint64_t first = check_index;
    while (first > snapshot_index_ + 1 && term_at(first - 1) == bad_term) --first;
    if (verbose) {
      dbg("AE NO term-mismatch i" + std::to_string(prev_index) + " mine=t" +
              std::to_string(bad_term) + " want=t" + std::to_string(prev_term) +
              " -> conflict=" + std::to_string(first),
          detail);
    }
    if (dirty) persist();
    return Message{"AER", {std::to_string(current_term_), "0", std::to_string(first)}};
  }

  for (const LogEntry& entry : entries) {
    if (has_index(entry.index)) {
      if (term_at(entry.index) == entry.term) continue;
      entrylog::truncated(entry.index, term_at(entry.index));
      log_.resize(entry.index - snapshot_index_ - 1);
    }
    log_.push_back(entry);
    entrylog::appended(entry.index, entry.term, entry.command);
    dirty = true;
  }

  // Only entries this message proved to match the leader may be committed. Our
  // log can still hold stale entries past them that a later message will
  // overwrite, so the bound is the last entry received, not the end of our log.
  const uint64_t last_new_entry = entries.empty() ? check_index : entries.back().index;
  if (leader_commit > commit_index_ && last_new_entry > commit_index_) {
    const uint64_t previous = commit_index_;
    commit_index_ = std::min(leader_commit, last_new_entry);
    if (debug::at(debug::kOn) && commit_index_ != previous) {
      dbg("COMMIT " + std::to_string(previous) + "->" + std::to_string(commit_index_) +
          " (leader lc=" + std::to_string(leader_commit) + ")");
    }
    record_commits(previous);
    apply_cv_.notify_all();
  }

  if (verbose) dbg("AE OK log=" + std::to_string(last_log_index()), detail);

  if (dirty) persist();
  return Message{"AER", {std::to_string(current_term_), "1", "0"}};
}

// Answers "would you vote for this candidate at that term?" without changing
// any state. Refused while we still hear from a leader: a leader that is alive
// for us should not be replaced just because one node lost touch with it.
Message RaftNode::handle_pre_vote(const Message& request, const std::string& peer) {
  const uint64_t term = request.unum(0);
  const int64_t candidate = request.num(1);
  const uint64_t cand_last_index = request.unum(2);
  const uint64_t cand_last_term = request.unum(3);

  std::lock_guard<std::mutex> guard(mutex_);
  const uint64_t my_last_index = last_log_index();
  const uint64_t my_last_term = term_at(my_last_index);
  const bool up_to_date = cand_last_term > my_last_term ||
                          (cand_last_term == my_last_term && cand_last_index >= my_last_index);
  const bool leader_alive =
      role_ == Role::Leader ||
      (leader_id_ >= 0 &&
       Clock::now() - last_heard_ < std::chrono::milliseconds(timing_.election_min_ms));

  std::string reason;
  if (term < current_term_) {
    reason = "stale-term " + std::to_string(term) + "<" + std::to_string(current_term_);
  } else if (leader_alive) {
    reason = "leader n" + std::to_string(leader_id_) + " is alive";
  } else if (!up_to_date) {
    reason = "log-behind";
  }
  const bool granted = reason.empty();
  if (debug::at(debug::kOn)) {
    dbg("PREVOTE n" + std::to_string(candidate) + " (" + peer + ") t" + std::to_string(term) +
        (granted ? " YES" : " NO " + reason));
  }
  return Message{"PVR", {std::to_string(current_term_), granted ? "1" : "0"}};
}

Message RaftNode::handle_install_snapshot(const Message& request, const std::string& peer) {
  const uint64_t term = request.unum(0);
  const int64_t leader = request.num(1);
  const uint64_t snap_index = request.unum(2);
  const uint64_t snap_term = request.unum(3);

  std::lock_guard<std::mutex> guard(mutex_);
  if (debug::at(debug::kOn)) {
    dbg("RECV IS<-n" + std::to_string(leader) + " (" + peer + ") t" + std::to_string(term) +
        " snap=" + std::to_string(snap_term) + "/" + std::to_string(snap_index));
  }
  if (term < current_term_) return Message{"ISR", {std::to_string(current_term_), "0"}};

  if (term > current_term_) {
    become_follower(term, "leader has newer term");
    persist();
  }
  role_ = Role::Follower;
  leader_id_ = leader;
  last_heard_ = Clock::now();
  election_timeout_ = random_election_timeout();

  // Already have everything the snapshot covers, and committed at that.
  if (snap_index <= commit_index_) return Message{"ISR", {std::to_string(current_term_), "1"}};

  Snapshot snapshot{snap_index, snap_term, ""};
  if (!from_hex(request.at(4), snapshot.data) || !state_machine_->restore(snapshot.data) ||
      !storage_->save_snapshot(snapshot)) {
    return Message{"ISR", {std::to_string(current_term_), "0"}};
  }

  // Keep any entries past the snapshot if our log agrees with it there;
  // otherwise the whole log is superseded.
  if (has_index(snap_index) && term_at(snap_index) == snap_term) {
    log_.erase(log_.begin(), log_.begin() + static_cast<std::ptrdiff_t>(snap_index - snapshot_index_));
  } else {
    log_.clear();
  }
  snapshot_index_ = snap_index;
  snapshot_term_ = snap_term;
  snapshot_data_ = std::move(snapshot.data);
  commit_index_ = snap_index;
  last_applied_ = snap_index;
  ++snapshots_installed_;
  persist();
  entrylog::write("INSTALL", snap_index, snap_term,
                  "snapshot from leader n" + std::to_string(leader) + " replaced the log up to here");
  if (debug::at(debug::kOn)) {
    dbg("INSTALLED snapshot i" + std::to_string(snap_index) + " t" + std::to_string(snap_term) +
        ", log keeps " + std::to_string(log_.size()));
  }
  return Message{"ISR", {std::to_string(current_term_), "1"}};
}

Message RaftNode::handle_client(const Message& request, const std::string& peer) {
  const bool verbose = debug::at(debug::kOn);
  if (verbose) dbg("CLIENT " + peer + " {" + request.at(0) + "}");

  ClientResult result = submit(request.at(0));

  Message reply;
  if (result.redirect && !result.leader_address.empty()) {
    reply = Message{"CLIENTR", {"REDIRECT", result.leader_address}};
    if (verbose) dbg("REPLY " + peer + " REDIRECT " + result.leader_address);
  } else if (result.redirect) {
    // No leader to point at — tell the client why instead of an empty redirect.
    reply = Message{"CLIENTR", {"ERR", result.error}};
    if (verbose) dbg("REPLY " + peer + " ERR " + result.error);
  } else if (!result.ok) {
    reply = Message{"CLIENTR", {"ERR", result.error}};
    if (verbose) dbg("REPLY " + peer + " ERR " + result.error);
  } else {
    reply = Message{"CLIENTR", {"OK", result.value}};
    if (verbose) dbg("REPLY " + peer + " OK " + result.value);
  }
  return reply;
}

Message RaftNode::handle_message(const Message& request, const std::string& peer) {
  if (!alive_) {
    if (debug::at(debug::kVerbose)) {
      dbg("IGNORE " + request.type + " from " + peer + " (killed)", debug::kVerbose);
    }
    return Message{"DEAD", {}};
  }

  if (request.type == kMsgRequestVote) return handle_request_vote(request, peer);
  if (request.type == kMsgAppendEntries) return handle_append_entries(request, peer);
  if (request.type == kMsgInstallSnapshot) return handle_install_snapshot(request, peer);
  if (request.type == kMsgPreVote) return handle_pre_vote(request, peer);
  if (request.type == kMsgClient) return handle_client(request, peer);
  if (request.type == kMsgStatus) return Message{"STATUSR", {status_json()}};
  return Message{"ERR", {"unknown message type"}};
}

NodeStatus RaftNode::status() const {
  std::lock_guard<std::mutex> guard(mutex_);
  NodeStatus s;
  s.node_id = id_;
  s.role = role_;
  s.term = current_term_;
  s.commit_index = commit_index_;
  s.last_applied = last_applied_;
  s.log_size = last_log_index();
  s.last_log_term = term_at(last_log_index());
  s.snapshot_index = snapshot_index_;
  s.log_entries = log_.size();
  s.snapshots_taken = snapshots_taken_;
  s.snapshots_sent = snapshots_sent_;
  s.snapshots_installed = snapshots_installed_;
  s.elections_started = elections_started_;
  s.prevotes_started = prevotes_started_;
  s.voted_for = voted_for_;
  s.leader_id = leader_id_;
  s.alive = alive_.load();
  s.keys = state_machine_->size();
  s.state_digest = fnv1a(state_machine_->serialize());
  s.last_command = last_command_;
  s.uptime_ms = static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - started_at_).count());
  if (role_ == Role::Leader) {
    for (const auto& [peer_id, matched] : match_index_) {
      PeerProgress progress;
      progress.peer_id = peer_id;
      progress.match_index = matched;
      auto it = next_index_.find(peer_id);
      progress.next_index = it == next_index_.end() ? 0 : it->second;
      s.peers.push_back(progress);
    }
  }
  return s;
}

std::string RaftNode::status_json() const {
  NodeStatus s = status();
  std::ostringstream out;
  out << "{"
      << "\"node_id\":" << s.node_id << ",\"role\":\"" << json_escape(role_name(s.role)) << "\""
      << ",\"term\":" << s.term << ",\"commit_index\":" << s.commit_index
      << ",\"last_applied\":" << s.last_applied << ",\"log_size\":" << s.log_size
      << ",\"last_log_term\":" << s.last_log_term << ",\"snapshot_index\":" << s.snapshot_index
      << ",\"log_entries\":" << s.log_entries << ",\"snapshots_taken\":" << s.snapshots_taken
      << ",\"snapshots_sent\":" << s.snapshots_sent
      << ",\"snapshots_installed\":" << s.snapshots_installed
      << ",\"elections_started\":" << s.elections_started
      << ",\"prevotes_started\":" << s.prevotes_started << ",\"voted_for\":" << s.voted_for
      << ",\"leader_id\":" << s.leader_id << ",\"keys\":" << s.keys
      << ",\"state_digest\":\"" << std::hex << s.state_digest << std::dec << "\""
      << ",\"uptime_ms\":" << s.uptime_ms << ",\"is_alive\":" << (s.alive ? "true" : "false")
      << ",\"timing\":\"" << json_escape(timing_.short_summary()) << "\""
      << ",\"last_command\":\"" << json_escape(s.last_command) << "\"" << ",\"peers\":[";
  for (size_t i = 0; i < s.peers.size(); ++i) {
    if (i > 0) out << ",";
    out << "{\"peer_id\":" << s.peers[i].peer_id << ",\"next_index\":" << s.peers[i].next_index
        << ",\"match_index\":" << s.peers[i].match_index << "}";
  }
  out << "]}";
  return out.str();
}

}  // namespace raft
