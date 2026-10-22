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
  // The log holds only entries after the last snapshot; these two describe the
  // entry the snapshot ends at (both 0 when there is no snapshot).
  uint64_t snapshot_index = 0;
  uint64_t snapshot_term = 0;
  std::vector<LogEntry> log;
};

// A compacted prefix of the log: the state machine as it stood after applying
// every entry up to and including `index`.
struct Snapshot {
  uint64_t index = 0;
  uint64_t term = 0;
  std::string data;
};

// Durable store for the Raft state that must survive a crash, in two files:
// raft_node_<id>.bin holds term, vote and the log since the last snapshot and is
// rewritten on every change; raft_node_<id>.snap holds the latest snapshot and
// is only rewritten when the log is compacted. Each save is a full rewrite into
// a temp file that is fsync'd and then atomically renamed over the real file, so
// neither file is ever half written. The snapshot is always saved before the
// log that depends on it is trimmed.
class Storage {
 public:
  explicit Storage(std::string path);

  bool load(PersistentState& out);
  bool save(const PersistentState& state);

  bool load_snapshot(Snapshot& out);
  bool save_snapshot(const Snapshot& snapshot);

  const std::string& path() const { return path_; }

 private:
  std::string path_;
  std::string snap_path_;
  std::string dir_path_;
};

}  // namespace raft
