#pragma once

#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <vector>

namespace raft {

// Results starting with this byte are errors that the command was applied
// as a no-op (e.g. WRONG_GROUP); the node reports them to the client as ERR.
constexpr char kErrorResult = '\x1c';

// Deterministic replicated state machine: a key-value map driven only by
// committed log commands, so every replica reaches the same state.
// Command grammar: "SET <key> <value>", "GET <key>", "DELETE <key>".
//
// Sharding (when built with shards > 0): keys hash to one of `shards` slots,
// fnv1a32(key) % shards, and this replica group serves only the slots it owns.
// Group 1 owns every slot at the start. A slot moves between groups with three
// commands, each idempotent for a given migration number `cfg`, so a
// coordinator can retry any of them after a crash:
//   SHARD_FREEZE  <slot> <cfg>          stop serving the slot; returns its data
//   SHARD_INSTALL <slot> <cfg> <hex>    start serving it with that data
//   SHARD_DROP    <slot> <cfg>          delete the frozen copy
//   SHARD_INFO                          which slots this group owns
// Requests for keys in a slot that is not owned, or is frozen, get
// "WRONG_GROUP" and change nothing. Because the freeze is ordered in the
// source group's log and the install in the destination's, no two groups ever
// serve a slot at the same time.
class StateMachine {
 public:
  explicit StateMachine(int shards = 0, int group = 1);

  std::string apply(const std::string& command);

  size_t size() const;
  std::map<std::string, std::string> snapshot() const;

  // Whole-state image for log compaction, and the inverse. restore() replaces
  // everything, and returns false (leaving the state untouched) on a bad blob.
  std::string serialize() const;
  bool restore(const std::string& blob);

  // "0,3,7" (frozen slots marked with *), for status displays.
  std::string owned_shards() const;

 private:
  struct Shard {
    bool owned = false;
    bool frozen = false;
    uint64_t cfg = 0;  // last migration number applied to this slot
  };

  std::string apply_shard_command(const std::vector<std::string>& words);
  std::string shard_data(int slot) const;
  std::string owned_shards_locked() const;
  int slot_of(const std::string& key) const;
  bool serves(const std::string& key) const;

  mutable std::mutex mutex_;
  std::map<std::string, std::string> data_;
  const int shard_count_;
  const int group_;
  std::vector<Shard> shards_;
};

std::string make_command(const std::string& op, const std::string& key,
                         const std::string& value = "");

}  // namespace raft
