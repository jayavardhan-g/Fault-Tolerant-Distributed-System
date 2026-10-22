#include "fault.h"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <sstream>
#include <thread>

#include "logging.h"

namespace raft {
namespace {

// Raft RPCs carry the sender's node id in field 1; that is how an inbound
// request is matched to a peer's rule (its source port is ephemeral).
bool is_peer_rpc(const std::string& type) {
  return type == "RV" || type == "PV" || type == "AE" || type == "IS";
}

void sleep_ms(int ms) {
  if (ms > 0) std::this_thread::sleep_for(std::chrono::milliseconds(ms));
}

}  // namespace

FaultyTransport::FaultyTransport(int self_id, const std::vector<PeerInfo>& cluster,
                                 Transport* inner)
    : self_id_(self_id), inner_(inner), rng_(std::random_device{}() ^ static_cast<unsigned>(self_id)) {
  for (const PeerInfo& peer : cluster) {
    if (peer.id != self_id) peer_ids_.push_back(peer.id);
  }
}

FaultRule FaultyTransport::rule_for(int peer_id) const {
  std::lock_guard<std::mutex> guard(mutex_);
  auto it = rules_.find(peer_id);
  return it == rules_.end() ? FaultRule{} : it->second;
}

bool FaultyTransport::roll(double probability) {
  if (probability <= 0.0) return false;
  std::lock_guard<std::mutex> guard(mutex_);
  return std::uniform_real_distribution<double>(0.0, 1.0)(rng_) < probability;
}

bool FaultyTransport::start(Handler handler) {
  return inner_->start([this, handler](const Message& request, const std::string& peer) {
    if (request.type == kMsgFault) return control(request);
    if (!is_peer_rpc(request.type)) return handler(request, peer);

    const FaultRule rule = rule_for(static_cast<int>(request.num(1)));
    if (rule.blocked) return Message{};  // empty type: close without replying
    Message reply = handler(request, peer);
    if (roll(rule.drop)) return Message{};  // handled, but the reply is lost
    return reply;
  });
}

void FaultyTransport::stop() { inner_->stop(); }

bool FaultyTransport::send(int peer_id, const Message& request, Message& reply, int timeout_ms) {
  const FaultRule rule = rule_for(peer_id);
  if (rule.blocked || roll(rule.drop)) {
    sleep_ms(timeout_ms);  // a lost message looks like silence, not an error
    return false;
  }
  if (rule.delay_max_ms > 0) {
    int delay = rule.delay_min_ms;
    {
      std::lock_guard<std::mutex> guard(mutex_);
      delay = std::uniform_int_distribution<int>(rule.delay_min_ms, rule.delay_max_ms)(rng_);
    }
    sleep_ms(delay);
  }
  return inner_->send(peer_id, request, reply, timeout_ms);
}

Message FaultyTransport::control(const Message& request) {
  const std::string& op = request.at(0);
  std::lock_guard<std::mutex> guard(mutex_);
  if (op == "clear") {
    rules_.clear();
    debug::emit(self_id_, debug::kOn, "FAULT cleared");
  } else if (op == "set") {
    FaultRule rule;
    rule.blocked = request.num(2) != 0;
    rule.drop = std::strtod(request.at(3).c_str(), nullptr);
    rule.delay_min_ms = static_cast<int>(request.num(4));
    rule.delay_max_ms = std::max(rule.delay_min_ms, static_cast<int>(request.num(5)));
    if (request.at(1) == "*") {
      for (int peer : peer_ids_) rules_[peer] = rule;
    } else {
      rules_[static_cast<int>(request.num(1))] = rule;
    }
    debug::emit(self_id_, debug::kOn,
                "FAULT n" + request.at(1) + " block=" + request.at(2) + " drop=" + request.at(3) +
                    " delay=" + request.at(4) + "-" + request.at(5));
  } else if (op != "show") {
    return Message{"FAULTR", {"ERR", "use set, clear or show"}};
  }

  std::ostringstream out;
  for (const auto& [peer, rule] : rules_) {
    if (!rule.blocked && rule.drop <= 0.0 && rule.delay_max_ms <= 0) continue;
    out << "n" << peer << ":" << (rule.blocked ? "blocked" : "open") << ",drop=" << rule.drop
        << ",delay=" << rule.delay_min_ms << "-" << rule.delay_max_ms << " ";
  }
  return Message{"FAULTR", {"OK", out.str()}};
}

}  // namespace raft
