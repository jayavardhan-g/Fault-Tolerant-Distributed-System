#pragma once

#include <string>
#include <vector>

// All the clocks Raft depends on, in one place.
//
// The defaults suit a wired LAN or loopback. On Wi-Fi, round trips of 100 ms or
// more make followers time out while a perfectly healthy leader is still
// heartbeating, which shows up as constant elections and a term counter that
// climbs into the thousands. Use a slower profile there.
//
// Every node in a cluster should use the same settings.

namespace raft {

struct Timing {
  int heartbeat_ms = 100;       // how often a leader contacts each follower
  int rpc_timeout_ms = 400;     // how long to wait for a reply before giving up
  int election_min_ms = 600;    // shortest wait before standing for election
  int election_max_ms = 1200;   // longest wait; the gap prevents split votes
  int quorum_window_ms = 1500;  // leader steps down if silent this long
  int client_timeout_ms = 2000; // how long a client write waits for a commit

  std::string summary() const {
    return "hb" + std::to_string(heartbeat_ms) + " rpc" + std::to_string(rpc_timeout_ms) + " el" +
           std::to_string(election_min_ms) + "-" + std::to_string(election_max_ms) + " q" +
           std::to_string(quorum_window_ms) + " cl" + std::to_string(client_timeout_ms);
  }

  // Compact form shared over telemetry so mismatched nodes are easy to spot.
  std::string short_summary() const {
    return "hb" + std::to_string(heartbeat_ms) + " el" + std::to_string(election_min_ms) + "-" +
           std::to_string(election_max_ms);
  }
};

// Named presets, chosen by --profile.
inline bool timing_profile(const std::string& name, Timing& out) {
  if (name == "lan") {
    out = Timing{100, 400, 600, 1200, 1500, 2000};
  } else if (name == "wifi") {
    out = Timing{250, 1000, 1500, 3000, 3500, 6000};
  } else if (name == "slow") {
    out = Timing{500, 2000, 3000, 6000, 7000, 12000};
  } else {
    return false;
  }
  return true;
}

// Raises any value that would break the algorithm, explaining each change.
// The relationships matter more than the absolute numbers: a follower must not
// time out while heartbeats are still arriving, and an election must have time
// to finish before the next one starts.
inline void validate_timing(Timing& t, std::vector<std::string>& notes) {
  auto raise = [&notes](int& value, int floor, const char* what, const char* why) {
    if (value >= floor) return;
    notes.push_back(std::string(what) + " raised to " + std::to_string(floor) + "ms (" + why + ")");
    value = floor;
  };

  raise(t.heartbeat_ms, 10, "heartbeat", "must be at least 10ms");
  raise(t.rpc_timeout_ms, t.heartbeat_ms, "rpc-timeout", "cannot be shorter than a heartbeat");
  raise(t.election_min_ms, 3 * t.heartbeat_ms, "election-min",
        "must allow several heartbeats to be missed before campaigning");
  raise(t.election_min_ms, t.rpc_timeout_ms + t.heartbeat_ms, "election-min",
        "must outlast one failed RPC");
  raise(t.election_max_ms, t.election_min_ms + t.election_min_ms / 2, "election-max",
        "needs a wide enough range to break split votes");
  raise(t.quorum_window_ms, t.election_max_ms, "quorum-window",
        "a leader should not step down sooner than a follower would campaign");
  raise(t.client_timeout_ms, t.election_max_ms + t.rpc_timeout_ms, "client-timeout",
        "a client should be able to wait out one election");
}

}  // namespace raft
