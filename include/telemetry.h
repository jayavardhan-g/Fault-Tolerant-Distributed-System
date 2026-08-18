#pragma once

#include <atomic>
#include <functional>
#include <string>
#include <thread>

#include "platform.h"

namespace raft {

// Tiny read-only status server on its own thread and port, so scraping metrics
// never blocks or perturbs the consensus threads. It answers any request with
// an HTTP 200 whose body is the JSON status payload, which makes it usable from
// curl, a browser, or a raw socket.
class Telemetry {
 public:
  using JsonProvider = std::function<std::string()>;

  Telemetry(int port, JsonProvider provider);
  ~Telemetry();

  bool start();
  void stop();

 private:
  void accept_loop();

  int port_;
  JsonProvider provider_;
  socket_t listen_fd_ = kInvalidSocket;
  std::atomic<bool> running_{false};
  std::thread thread_;
};

}  // namespace raft
