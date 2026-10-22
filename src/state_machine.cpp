#include "state_machine.h"

#include <cstdint>
#include <cstring>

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

}  // namespace

std::string StateMachine::apply(const std::string& command) {
  std::string op, key, value;
  parse(command, op, key, value);

  std::lock_guard<std::mutex> guard(mutex_);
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

std::string StateMachine::serialize() const {
  std::lock_guard<std::mutex> guard(mutex_);
  std::string out = "KV1";
  put_u32(out, static_cast<uint32_t>(data_.size()));
  for (const auto& [key, value] : data_) {
    put_string(out, key);
    put_string(out, value);
  }
  return out;
}

bool StateMachine::restore(const std::string& blob) {
  if (blob.compare(0, 3, "KV1") != 0) return false;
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
  data_ = std::move(data);
  return true;
}

std::string make_command(const std::string& op, const std::string& key, const std::string& value) {
  std::string command = op + " " + key;
  if (!value.empty()) command += " " + value;
  return command;
}

}  // namespace raft
