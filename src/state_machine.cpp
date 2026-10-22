#include "state_machine.h"

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <sstream>

#include "codec.h"

namespace raft {
namespace {

void put_u32(std::string& out, uint32_t value) {
  for (int shift = 0; shift < 32; shift += 8) out.push_back(static_cast<char>(value >> shift));
}

void put_string(std::string& out, const std::string& text) {
  put_u32(out, static_cast<uint32_t>(text.size()));
  out += text;
}

// Little-endian on the wire regardless of the host, so a snapshot made on one
// machine installs on any other.
bool get_u32(const std::string& in, size_t& pos, uint32_t& value) {
  if (pos + 4 > in.size()) return false;
  value = 0;
  for (int i = 0; i < 4; ++i) {
    value |= static_cast<uint32_t>(static_cast<unsigned char>(in[pos + i])) << (8 * i);
  }
  pos += 4;
  return true;
}

bool get_string(const std::string& in, size_t& pos, std::string& text) {
  uint32_t size = 0;
  if (!get_u32(in, pos, size) || pos + size > in.size()) return false;
  text.assign(in, pos, size);
  pos += size;
  return true;
}

// Splits "SET key the rest of the line" into op, key and everything after it.
void parse(const std::string& command, std::string& op, std::string& key, std::string& value) {
  size_t first = command.find(' ');
  if (first == std::string::npos) {
    op = command;
    return;
  }
  op = command.substr(0, first);

  size_t second = command.find(' ', first + 1);
  if (second == std::string::npos) {
    key = command.substr(first + 1);
    return;
  }
  key = command.substr(first + 1, second - first - 1);
  value = command.substr(second + 1);
}

void put_u64(std::string& out, uint64_t value) {
  put_u32(out, static_cast<uint32_t>(value));
  put_u32(out, static_cast<uint32_t>(value >> 32));
}

bool get_u64(const std::string& in, size_t& pos, uint64_t& value) {
  uint32_t lo = 0, hi = 0;
  if (!get_u32(in, pos, lo) || !get_u32(in, pos, hi)) return false;
  value = (static_cast<uint64_t>(hi) << 32) | lo;
  return true;
}

std::vector<std::string> words_of(const std::string& text) {
  std::vector<std::string> words;
  std::istringstream stream(text);
  std::string word;
  while (stream >> word) words.push_back(word);
  return words;
}

std::string wrong_group(int slot) {
  return std::string(1, kErrorResult) + "WRONG_GROUP shard " + std::to_string(slot);
}

}  // namespace

StateMachine::StateMachine(int shards, int group)
    : shard_count_(shards > 0 ? shards : 0), group_(group) {
  shards_.resize(static_cast<size_t>(shard_count_));
  for (Shard& shard : shards_) shard.owned = group_ == 1;
}

int StateMachine::slot_of(const std::string& key) const {
  return static_cast<int>(fnv1a32(key) % static_cast<uint32_t>(shard_count_));
}

// Caller holds mutex_.
bool StateMachine::serves(const std::string& key) const {
  if (shard_count_ == 0) return true;
  const Shard& shard = shards_[static_cast<size_t>(slot_of(key))];
  return shard.owned && !shard.frozen;
}

// Caller holds mutex_.
std::string StateMachine::shard_data(int slot) const {
  std::string out;
  uint32_t count = 0;
  std::string body;
  for (const auto& [key, value] : data_) {
    if (slot_of(key) != slot) continue;
    put_string(body, key);
    put_string(body, value);
    ++count;
  }
  put_u32(out, count);
  return out + body;
}

// Caller holds mutex_.
std::string StateMachine::apply_shard_command(const std::vector<std::string>& words) {
  const std::string& op = words[0];
  if (shard_count_ == 0) return "ERR sharding is off (start nodes with --shards)";
  if (op == "SHARD_INFO") return "OK " + owned_shards_locked();
  if (words.size() < 3) return "ERR usage: " + op + " <slot> <cfg>";

  const int slot = std::atoi(words[1].c_str());
  const uint64_t cfg = std::strtoull(words[2].c_str(), nullptr, 10);
  if (slot < 0 || slot >= shard_count_) return "ERR no such shard";
  Shard& shard = shards_[static_cast<size_t>(slot)];

  if (op == "SHARD_FREEZE") {
    if (shard.owned && shard.frozen && shard.cfg == cfg) return "OK " + to_hex(shard_data(slot));
    if (!shard.owned || shard.frozen) return "ERR not the owner of shard " + words[1];
    shard.frozen = true;
    shard.cfg = cfg;
    return "OK " + to_hex(shard_data(slot));
  }
  if (op == "SHARD_INSTALL") {
    if (cfg <= shard.cfg) return "OK";  // this migration, or a later one, already happened
    if (shard.owned) return "ERR already own shard " + words[1];
    std::string blob;
    if (words.size() < 4 || !from_hex(words[3], blob)) return "ERR bad shard data";
    size_t pos = 0;
    uint32_t count = 0;
    if (!get_u32(blob, pos, count)) return "ERR bad shard data";
    std::map<std::string, std::string> incoming;
    for (uint32_t i = 0; i < count; ++i) {
      std::string key, value;
      if (!get_string(blob, pos, key) || !get_string(blob, pos, value)) return "ERR bad shard data";
      incoming.emplace(std::move(key), std::move(value));
    }
    for (auto& [key, value] : incoming) data_[key] = std::move(value);
    shard.owned = true;
    shard.frozen = false;
    shard.cfg = cfg;
    return "OK";
  }
  if (op == "SHARD_DROP") {
    if (!shard.owned) return "OK";  // already dropped
    if (!shard.frozen || shard.cfg != cfg) return "ERR shard " + words[1] + " is not frozen for " + words[2];
    for (auto it = data_.begin(); it != data_.end();) {
      it = slot_of(it->first) == slot ? data_.erase(it) : std::next(it);
    }
    shard.owned = false;
    shard.frozen = false;
    return "OK";
  }
  return "ERR unknown command";
}

std::string StateMachine::apply(const std::string& command) {
  std::string op, key, value;
  parse(command, op, key, value);

  std::lock_guard<std::mutex> guard(mutex_);
  if (op.compare(0, 6, "SHARD_") == 0) return apply_shard_command(words_of(command));
  if ((op == "SET" || op == "GET" || op == "DELETE") && !serves(key)) {
    return wrong_group(slot_of(key));
  }
  if (op == "SET") {
    data_[key] = value;
    return "OK";
  }
  if (op == "GET") {
    auto it = data_.find(key);
    return it == data_.end() ? "NIL" : it->second;
  }
  if (op == "DELETE") {
    return data_.erase(key) > 0 ? "OK" : "NIL";
  }
  if (op == "NOOP") {
    return "OK";
  }
  return "ERR unknown command";
}

size_t StateMachine::size() const {
  std::lock_guard<std::mutex> guard(mutex_);
  return data_.size();
}

std::map<std::string, std::string> StateMachine::snapshot() const {
  std::lock_guard<std::mutex> guard(mutex_);
  return data_;
}

// KV2 = KV1's key-value pairs followed by the ownership of every slot.
std::string StateMachine::serialize() const {
  std::lock_guard<std::mutex> guard(mutex_);
  std::string out = "KV2";
  put_u32(out, static_cast<uint32_t>(data_.size()));
  for (const auto& [key, value] : data_) {
    put_string(out, key);
    put_string(out, value);
  }
  put_u32(out, static_cast<uint32_t>(shards_.size()));
  for (const Shard& shard : shards_) {
    out.push_back(static_cast<char>((shard.owned ? 1 : 0) | (shard.frozen ? 2 : 0)));
    put_u64(out, shard.cfg);
  }
  return out;
}

bool StateMachine::restore(const std::string& blob) {
  const bool v1 = blob.compare(0, 3, "KV1") == 0;
  if (!v1 && blob.compare(0, 3, "KV2") != 0) return false;
  size_t pos = 3;
  uint32_t count = 0;
  if (!get_u32(blob, pos, count)) return false;
  std::map<std::string, std::string> data;
  for (uint32_t i = 0; i < count; ++i) {
    std::string key, value;
    if (!get_string(blob, pos, key) || !get_string(blob, pos, value)) return false;
    data.emplace(std::move(key), std::move(value));
  }

  std::lock_guard<std::mutex> guard(mutex_);
  std::vector<Shard> shards(static_cast<size_t>(shard_count_));
  for (Shard& shard : shards) shard.owned = group_ == 1;
  if (!v1) {
    uint32_t saved = 0;
    if (!get_u32(blob, pos, saved)) return false;
    // A snapshot from a node with a different --shards setting cannot be
    // mapped onto this one.
    if (saved != shards.size()) return false;
    for (Shard& shard : shards) {
      if (pos >= blob.size()) return false;
      const int flags = static_cast<unsigned char>(blob[pos++]);
      shard.owned = (flags & 1) != 0;
      shard.frozen = (flags & 2) != 0;
      if (!get_u64(blob, pos, shard.cfg)) return false;
    }
  }
  data_ = std::move(data);
  shards_ = std::move(shards);
  return true;
}

std::string StateMachine::owned_shards() const {
  std::lock_guard<std::mutex> guard(mutex_);
  return owned_shards_locked();
}

// Caller holds mutex_.
std::string StateMachine::owned_shards_locked() const {
  std::string out;
  for (size_t i = 0; i < shards_.size(); ++i) {
    if (!shards_[i].owned) continue;
    if (!out.empty()) out += ",";
    out += std::to_string(i) + (shards_[i].frozen ? "*" : "");
  }
  return out;
}

std::string make_command(const std::string& op, const std::string& key, const std::string& value) {
  std::string command = op + " " + key;
  if (!value.empty()) command += " " + value;
  return command;
}

}  // namespace raft
