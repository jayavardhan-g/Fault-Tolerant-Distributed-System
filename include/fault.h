#pragma once

#include <map>
#include <mutex>
#include <random>
#include <string>
#include <vector>

#include "transport.h"

namespace raft {

// What happens to traffic between this node and one peer.
struct FaultRule {
  bool blocked = false;  // partition: nothing gets through, either way
  double drop = 0.0;     // chance an outbound request, or our reply to one, is lost
  int delay_min_ms = 0;  // extra latency added before each outbound request
  int delay_max_ms = 0;
};

constexpr const char* kMsgFault = "FAULT";

// In-process network fault injection, wrapped around a real transport so no
// root access (iptables, tc) is needed. Each node applies its own rules, per
// peer, to the traffic it sends and receives:
//
//   outbound request  blocked or dropped -> the RPC fails after its timeout,
//                     as it would on a real network; otherwise it is delayed
//   inbound request   from a blocked peer -> discarded unanswered
//                     otherwise handled, and the reply dropped with `drop`
//
// Only Raft traffic between nodes is affected. Client requests always get
// through, so a client can still reach a leader stranded in a minority.
//
// Rules change at runtime through a FAULT message on the raft port; the test
// scripts use it to partition and heal the cluster:
//   FAULT set <peer|*> <block 0|1> <drop 0..1> <delay_min_ms> <delay_max_ms>
//   FAULT clear
//   FAULT show
class FaultyTransport : public Transport {
 public:
  FaultyTransport(int self_id, const std::vector<PeerInfo>& cluster, Transport* inner);

  bool start(Handler handler) override;
  void stop() override;
  bool send(int peer_id, const Message& request, Message& reply, int timeout_ms) override;

 private:
  Message control(const Message& request);
  FaultRule rule_for(int peer_id) const;
  bool roll(double probability);

  int self_id_;
  std::vector<int> peer_ids_;
  Transport* inner_;
  mutable std::mutex mutex_;
  std::map<int, FaultRule> rules_;
  std::mt19937 rng_;
};

}  // namespace raft
