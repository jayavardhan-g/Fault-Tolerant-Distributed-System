#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "platform.h"

namespace raft {

struct PeerInfo {
  int id = 0;
  std::string host;
  int port = 0;

  std::string address() const { return host + ":" + std::to_string(port); }
};

// A message is a type tag plus a flat list of string fields. Nested data (a
// batch of log entries) is packed by the caller into a single field using the
// kEntrySeparator / kPartSeparator characters below.
struct Message {
  std::string type;
  std::vector<std::string> fields;

  const std::string& at(size_t i) const;
  int64_t num(size_t i) const;
  uint64_t unum(size_t i) const;
};

constexpr char kFieldSeparator = '\x1f';
constexpr char kEntrySeparator = '\x1e';
constexpr char kPartSeparator = '\x1d';

std::string encode_message(const Message& msg);
Message decode_message(const std::string& payload);
std::vector<std::string> split(const std::string& text, char sep);

// Blocking request/response transport. Every request gets exactly one reply.
class Transport {
 public:
  // The second argument is the caller's "ip:port", used for debug logging.
  using Handler = std::function<Message(const Message&, const std::string&)>;

  virtual ~Transport() = default;

  virtual bool start(Handler handler) = 0;
  virtual void stop() = 0;
  virtual bool send(int peer_id, const Message& request, Message& reply, int timeout_ms) = 0;
};

// TCP transport: one listener thread, one thread per inbound connection, and a
// cached outbound connection per peer. Frames are length-prefixed so partial
// reads and coalesced packets are handled correctly.
class TcpTransport : public Transport {
 public:
  TcpTransport(int self_id, std::vector<PeerInfo> cluster);
  ~TcpTransport() override;

  bool start(Handler handler) override;
  void stop() override;
  bool send(int peer_id, const Message& request, Message& reply, int timeout_ms) override;

 private:
  void accept_loop();
  void connection_loop(socket_t sock, std::string peer);
  socket_t connected_socket(const PeerInfo& peer, int timeout_ms);

  int self_id_;
  std::vector<PeerInfo> cluster_;
  Handler handler_;
  socket_t listen_fd_ = kInvalidSocket;
  std::atomic<bool> running_{false};
  std::thread accept_thread_;

  std::mutex conn_mutex_;
  std::map<int, socket_t> peer_sockets_;
  std::map<int, std::unique_ptr<std::mutex>> peer_locks_;
};

// One-shot request to an arbitrary address, used by the client shell to follow
// leader redirections.
bool tcp_call(const std::string& host, int port, const Message& request, Message& reply,
              int timeout_ms);

bool write_frame(socket_t sock, const std::string& payload);
bool read_frame(socket_t sock, std::string& payload);
socket_t open_listener(int port);
void set_socket_timeout(socket_t sock, int timeout_ms);

}  // namespace raft
