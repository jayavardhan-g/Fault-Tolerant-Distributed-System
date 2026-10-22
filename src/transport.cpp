#include "transport.h"

#include <cstdlib>
#include <cstring>

namespace raft {
namespace {

const std::string kEmpty;

bool send_all(socket_t sock, const char* data, size_t size) {
  size_t sent = 0;
  while (sent < size) {
    ssize_type n = socket_send(sock, data + sent, size - sent);
    if (n <= 0) {
      if (n < 0 && socket_interrupted()) continue;
      return false;
    }
    sent += static_cast<size_t>(n);
  }
  return true;
}

bool recv_all(socket_t sock, char* data, size_t size) {
  size_t got = 0;
  while (got < size) {
    ssize_type n = socket_recv(sock, data + got, size - got);
    if (n <= 0) {
      if (n < 0 && socket_interrupted()) continue;
      return false;
    }
    got += static_cast<size_t>(n);
  }
  return true;
}

socket_t connect_with_timeout(const std::string& host, int port, int timeout_ms) {
  socket_startup();
  socket_t sock = ::socket(AF_INET, SOCK_STREAM, 0);
  if (sock == kInvalidSocket) return kInvalidSocket;

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(static_cast<uint16_t>(port));
  if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
    close_socket(sock);
    return kInvalidSocket;
  }

  set_nonblocking(sock, true);
  int rc = ::connect(sock, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
  if (rc != 0) {
    if (!socket_would_block()) {
      close_socket(sock);
      return kInvalidSocket;
    }
    if (wait_ready(sock, timeout_ms, true) <= 0 || socket_error_code(sock) != 0) {
      close_socket(sock);
      return kInvalidSocket;
    }
  }

  set_nonblocking(sock, false);
  set_socket_options(sock, timeout_ms);
  return sock;
}

}  // namespace

const std::string& Message::at(size_t i) const {
  return i < fields.size() ? fields[i] : kEmpty;
}

int64_t Message::num(size_t i) const {
  const std::string& value = at(i);
  if (value.empty()) return 0;
  return std::strtoll(value.c_str(), nullptr, 10);
}

uint64_t Message::unum(size_t i) const {
  const std::string& value = at(i);
  if (value.empty()) return 0;
  return std::strtoull(value.c_str(), nullptr, 10);
}

std::vector<std::string> split(const std::string& text, char sep) {
  std::vector<std::string> parts;
  if (text.empty()) return parts;
  size_t start = 0;
  while (true) {
    size_t pos = text.find(sep, start);
    if (pos == std::string::npos) {
      parts.push_back(text.substr(start));
      break;
    }
    parts.push_back(text.substr(start, pos - start));
    start = pos + 1;
  }
  return parts;
}

std::string encode_message(const Message& msg) {
  std::string out = msg.type;
  for (const std::string& field : msg.fields) {
    out.push_back(kFieldSeparator);
    out.append(field);
  }
  return out;
}

Message decode_message(const std::string& payload) {
  Message msg;
  std::vector<std::string> parts = split(payload, kFieldSeparator);
  if (parts.empty()) return msg;
  msg.type = parts[0];
  msg.fields.assign(parts.begin() + 1, parts.end());
  return msg;
}

bool write_frame(socket_t sock, const std::string& payload) {
  uint32_t len = htonl(static_cast<uint32_t>(payload.size()));
  char header[4];
  std::memcpy(header, &len, 4);
  if (!send_all(sock, header, 4)) return false;
  return send_all(sock, payload.data(), payload.size());
}

bool read_frame(socket_t sock, std::string& payload) {
  char header[4];
  if (!recv_all(sock, header, 4)) return false;
  uint32_t len = 0;
  std::memcpy(&len, header, 4);
  len = ntohl(len);
  if (len > (32u << 20)) return false;
  payload.assign(len, '\0');
  if (len == 0) return true;
  return recv_all(sock, payload.data(), len);
}

void set_socket_timeout(socket_t sock, int timeout_ms) { set_socket_options(sock, timeout_ms); }

socket_t open_listener(int port) {
  socket_startup();
  socket_t sock = ::socket(AF_INET, SOCK_STREAM, 0);
  if (sock == kInvalidSocket) return kInvalidSocket;
  set_reuse_address(sock);

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = INADDR_ANY;
  addr.sin_port = htons(static_cast<uint16_t>(port));

  if (::bind(sock, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0 ||
      ::listen(sock, 64) != 0) {
    close_socket(sock);
    return kInvalidSocket;
  }
  return sock;
}

bool tcp_call(const std::string& host, int port, const Message& request, Message& reply,
              int timeout_ms) {
  socket_t sock = connect_with_timeout(host, port, timeout_ms);
  if (sock == kInvalidSocket) return false;

  bool ok = write_frame(sock, encode_message(request));
  std::string payload;
  ok = ok && read_frame(sock, payload);
  close_socket(sock);
  if (!ok) return false;

  reply = decode_message(payload);
  return true;
}

TcpTransport::TcpTransport(int self_id, std::vector<PeerInfo> cluster)
    : self_id_(self_id), cluster_(std::move(cluster)) {}

TcpTransport::~TcpTransport() { stop(); }

bool TcpTransport::start(Handler handler) {
  handler_ = std::move(handler);

  int port = 0;
  for (const PeerInfo& peer : cluster_) {
    if (peer.id == self_id_) port = peer.port;
  }
  if (port == 0) return false;

  listen_fd_ = open_listener(port);
  if (listen_fd_ == kInvalidSocket) return false;

  running_ = true;
  accept_thread_ = std::thread([this] { accept_loop(); });
  return true;
}

void TcpTransport::stop() {
  if (!running_.exchange(false)) return;
  if (listen_fd_ != kInvalidSocket) {
    shutdown_socket(listen_fd_);
    close_socket(listen_fd_);
    listen_fd_ = kInvalidSocket;
  }
  if (accept_thread_.joinable()) accept_thread_.join();

  std::lock_guard<std::mutex> guard(conn_mutex_);
  for (auto& [id, sock] : peer_sockets_) close_socket(sock);
  peer_sockets_.clear();
}

void TcpTransport::accept_loop() {
  while (running_) {
    if (wait_ready(listen_fd_, 200, false) <= 0) continue;

    std::string peer;
    socket_t sock = accept_client(listen_fd_, &peer);
    if (sock == kInvalidSocket) continue;
    set_socket_options(sock, 5000);
    std::thread([this, sock, peer] { connection_loop(sock, peer); }).detach();
  }
}

void TcpTransport::connection_loop(socket_t sock, std::string peer) {
  std::string payload;
  while (running_ && read_frame(sock, payload)) {
    Message reply = handler_(decode_message(payload), peer);
    // An empty reply means "say nothing": the fault injector uses it to lose
    // a message, and the caller sees the connection drop.
    if (reply.type.empty() || !write_frame(sock, encode_message(reply))) break;
  }
  close_socket(sock);
}

socket_t TcpTransport::connected_socket(const PeerInfo& peer, int timeout_ms) {
  {
    std::lock_guard<std::mutex> guard(conn_mutex_);
    auto it = peer_sockets_.find(peer.id);
    if (it != peer_sockets_.end()) return it->second;
  }

  socket_t sock = connect_with_timeout(peer.host, peer.port, timeout_ms);
  if (sock == kInvalidSocket) return kInvalidSocket;

  std::lock_guard<std::mutex> guard(conn_mutex_);
  peer_sockets_[peer.id] = sock;
  return sock;
}

bool TcpTransport::send(int peer_id, const Message& request, Message& reply, int timeout_ms) {
  const PeerInfo* peer = nullptr;
  for (const PeerInfo& candidate : cluster_) {
    if (candidate.id == peer_id) peer = &candidate;
  }
  if (peer == nullptr || !running_) return false;

  std::mutex* peer_lock = nullptr;
  {
    std::lock_guard<std::mutex> guard(conn_mutex_);
    auto& slot = peer_locks_[peer_id];
    if (!slot) slot = std::make_unique<std::mutex>();
    peer_lock = slot.get();
  }
  std::lock_guard<std::mutex> rpc_guard(*peer_lock);

  // Two attempts: the cached connection may have been closed by the peer.
  for (int attempt = 0; attempt < 2; ++attempt) {
    socket_t sock = connected_socket(*peer, timeout_ms);
    if (sock == kInvalidSocket) return false;

    std::string payload;
    if (write_frame(sock, encode_message(request)) && read_frame(sock, payload)) {
      reply = decode_message(payload);
      return true;
    }

    std::lock_guard<std::mutex> guard(conn_mutex_);
    auto it = peer_sockets_.find(peer_id);
    if (it != peer_sockets_.end()) {
      close_socket(it->second);
      peer_sockets_.erase(it);
    }
  }
  return false;
}

}  // namespace raft
