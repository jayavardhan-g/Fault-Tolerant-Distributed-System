#pragma once

#include <cstdint>
#include <string>
#include <vector>

namespace raft {

struct LogEntry {
  uint64_t term = 0;
  uint64_t index = 0;
  std::string command;
};

struct PersistentState {
  uint64_t current_term = 0;
  int64_t voted_for = -1;
  std::vector<LogEntry> log;
};

// Durable store for the three pieces of Raft state that must survive a crash.
// Every save() is a full rewrite into a temp file that is fsync'd and then
// atomically renamed over the real file, so the file is never half written.
class Storage {
 public:
  explicit Storage(std::string path);

  bool load(PersistentState& out);
  bool save(const PersistentState& state);

  const std::string& path() const { return path_; }

 private:
  std::string path_;
  std::string tmp_path_;
  std::string dir_path_;
};

}  // namespace raft
