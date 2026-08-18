#include "state_machine.h"

namespace raft {
namespace {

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

std::string make_command(const std::string& op, const std::string& key, const std::string& value) {
  std::string command = op + " " + key;
  if (!value.empty()) command += " " + value;
  return command;
}

}  // namespace raft
