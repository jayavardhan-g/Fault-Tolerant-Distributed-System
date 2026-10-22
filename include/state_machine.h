#pragma once

#include <map>
#include <mutex>
#include <string>

namespace raft {

// Deterministic replicated state machine: a key-value map driven only by
// committed log commands, so every replica reaches the same state.
// Command grammar: "SET <key> <value>", "GET <key>", "DELETE <key>".
class StateMachine {
 public:
  std::string apply(const std::string& command);

  size_t size() const;
  std::map<std::string, std::string> snapshot() const;

  // Whole-state image for log compaction, and the inverse. restore() replaces
  // everything, and returns false (leaving the state untouched) on a bad blob.
  std::string serialize() const;
  bool restore(const std::string& blob);

 private:
  mutable std::mutex mutex_;
  std::map<std::string, std::string> data_;
};

std::string make_command(const std::string& op, const std::string& key,
                         const std::string& value = "");

}  // namespace raft
