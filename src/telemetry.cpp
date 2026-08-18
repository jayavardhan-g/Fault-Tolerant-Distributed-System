#include "telemetry.h"

#include "transport.h"

namespace raft
{

  Telemetry::Telemetry(int port, JsonProvider provider)
      : port_(port), provider_(std::move(provider)) {}

  Telemetry::~Telemetry() { stop(); }

  bool Telemetry::start()
  {
    listen_fd_ = open_listener(port_);
    if (listen_fd_ == kInvalidSocket)
      return false;
    running_ = true;
    thread_ = std::thread([this]
                          { accept_loop(); });
    return true;
  }

  void Telemetry::stop()
  {
    if (!running_.exchange(false))
      return;
    if (listen_fd_ != kInvalidSocket)
    {
      shutdown_socket(listen_fd_);
      close_socket(listen_fd_);
      listen_fd_ = kInvalidSocket;
    }
    if (thread_.joinable())
      thread_.join();
  }

  void Telemetry::accept_loop()
  {
    while (running_)
    {
      if (wait_ready(listen_fd_, 200, false) <= 0)
        continue;

      socket_t sock = accept_client(listen_fd_, nullptr);
      if (sock == kInvalidSocket)
        continue;
      set_socket_timeout(sock, 1000);

      char scratch[1024];
      socket_recv(sock, scratch, sizeof(scratch));

      const std::string body = provider_();
      std::string response = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n";
      response += "Content-Length: " + std::to_string(body.size()) + "\r\n";
      response += "Connection: close\r\n\r\n" + body;
      socket_send(sock, response.data(), response.size());
      close_socket(sock);
    }
  }

} // namespace raft
