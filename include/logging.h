#pragma once

#include <atomic>
#include <chrono>
#include <ctime>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>

// Two separate outputs, on purpose:
//
//   entrylog  the replicated log itself — one line per entry as it is appended
//             and again as it commits. Always written to a file.
//   debug     running commentary (elections, votes, peers going down) for the
//             console, off unless --debug is given.

namespace raft {

namespace logdetail {

inline std::mutex g_mutex;  // shared: std::localtime is not thread safe

// Caller must hold g_mutex.
inline std::string timestamp() {
  using namespace std::chrono;
  const auto now = system_clock::now();
  const auto ms = duration_cast<milliseconds>(now.time_since_epoch()) % 1000;
  const std::time_t seconds = system_clock::to_time_t(now);

  const std::tm* parts = std::localtime(&seconds);
  if (parts == nullptr) return "??:??:??.???";

  std::ostringstream out;
  out << std::put_time(parts, "%H:%M:%S") << "." << std::setfill('0') << std::setw(3)
      << ms.count();
  return out.str();
}

}  // namespace logdetail

// --------------------------------------------------------------------------
// The Raft log, written to disk as it changes.
// --------------------------------------------------------------------------
namespace entrylog {

inline std::ofstream g_stream;

inline bool enabled() { return g_stream.is_open(); }

inline bool open(const std::string& path, int node_id) {
  std::lock_guard<std::mutex> guard(logdetail::g_mutex);
  g_stream.open(path, std::ios::app);
  if (!g_stream.is_open()) return false;
  g_stream << "\n=== node " << node_id << " log opened " << logdetail::timestamp() << " ===\n";
  g_stream << "time          event     index  term  command\n";
  g_stream.flush();
  return true;
}

inline void close() {
  std::lock_guard<std::mutex> guard(logdetail::g_mutex);
  if (g_stream.is_open()) g_stream.close();
}

inline void write(const char* event, uint64_t index, uint64_t term, const std::string& command) {
  std::lock_guard<std::mutex> guard(logdetail::g_mutex);
  if (!g_stream.is_open()) return;
  g_stream << logdetail::timestamp() << "  " << std::left << std::setw(8) << event << "  "
           << std::right << std::setw(5) << index << "  " << std::setw(4) << term << "  "
           << command << "\n";
  g_stream.flush();  // flushed per line so `tail -f` is live
}

// An entry was added to this node's log — from a client on the leader, or from
// AppendEntries on a follower.
inline void appended(uint64_t index, uint64_t term, const std::string& command) {
  write("APPEND", index, term, command);
}

// An entry is now safely stored on a majority and will never be undone.
inline void committed(uint64_t index, uint64_t term, const std::string& command) {
  write("COMMIT", index, term, command);
}

// Entries from this index on disagreed with the leader and were discarded.
inline void truncated(uint64_t index, uint64_t term) {
  write("DROP", index, term, "conflicted with leader, discarded from here");
}

}  // namespace entrylog

// --------------------------------------------------------------------------
// Console commentary.
// --------------------------------------------------------------------------
namespace debug {

enum Level { kOff = 0, kOn = 1, kVerbose = 2 };

inline std::atomic<int> g_console{kOff};

inline void set_console_level(Level level) { g_console.store(level); }
inline Level console_level() { return static_cast<Level>(g_console.load()); }
inline bool at(Level wanted) { return g_console.load() >= wanted; }

inline void emit(int node_id, Level level, const std::string& message) {
  if (g_console.load() < level) return;
  std::lock_guard<std::mutex> guard(logdetail::g_mutex);
  std::cout << logdetail::timestamp() << " n" << node_id << " " << message << std::endl;
}

}  // namespace debug
}  // namespace raft
