#pragma once

// Thin compatibility layer so the same source builds on Linux, macOS and
// Windows (MinGW / MSYS2). Everything the rest of the code needs from the OS —
// sockets, waiting on a socket, file sync, atomic file replacement — goes
// through the helpers below.

#ifdef _WIN32

#ifndef _WIN32_WINNT
#define _WIN32_WINNT 0x0601
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif

#include <winsock2.h>
#include <ws2tcpip.h>
// windows.h must come after winsock2.h
#include <windows.h>

#include <fcntl.h>
#include <io.h>
#include <sys/stat.h>

#else

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

#endif

#include <cerrno>
#include <cstddef>
#include <cstdio>
#include <string>

namespace raft {

#ifdef _WIN32
using socket_t = SOCKET;
inline const socket_t kInvalidSocket = INVALID_SOCKET;
#else
using socket_t = int;
inline const socket_t kInvalidSocket = -1;
#endif

using ssize_type = std::ptrdiff_t;

// Winsock needs a one-time init; on POSIX this does nothing.
inline void socket_startup() {
#ifdef _WIN32
  static const bool started = [] {
    WSADATA data;
    return WSAStartup(MAKEWORD(2, 2), &data) == 0;
  }();
  (void)started;
#endif
}

inline void close_socket(socket_t sock) {
  if (sock == kInvalidSocket) return;
#ifdef _WIN32
  ::closesocket(sock);
#else
  ::close(sock);
#endif
}

inline void shutdown_socket(socket_t sock) {
#ifdef _WIN32
  ::shutdown(sock, SD_BOTH);
#else
  ::shutdown(sock, SHUT_RDWR);
#endif
}

inline bool socket_would_block() {
#ifdef _WIN32
  const int err = WSAGetLastError();
  return err == WSAEWOULDBLOCK || err == WSAEINPROGRESS;
#else
  return errno == EWOULDBLOCK || errno == EAGAIN || errno == EINPROGRESS;
#endif
}

inline bool socket_interrupted() {
#ifdef _WIN32
  return false;
#else
  return errno == EINTR;
#endif
}

inline void set_nonblocking(socket_t sock, bool enable) {
#ifdef _WIN32
  u_long mode = enable ? 1 : 0;
  ::ioctlsocket(sock, FIONBIO, &mode);
#else
  int flags = ::fcntl(sock, F_GETFL, 0);
  if (flags < 0) return;
  ::fcntl(sock, F_SETFL, enable ? (flags | O_NONBLOCK) : (flags & ~O_NONBLOCK));
#endif
}

// Waits for a single socket. Returns >0 ready, 0 timeout, <0 error.
// select() is used on both platforms because it behaves identically for the
// single-socket case, unlike poll/WSAPoll.
inline int wait_ready(socket_t sock, int timeout_ms, bool for_write) {
  fd_set set;
  FD_ZERO(&set);
  FD_SET(sock, &set);

  timeval tv;
  tv.tv_sec = static_cast<long>(timeout_ms / 1000);
  tv.tv_usec = static_cast<long>((timeout_ms % 1000) * 1000);

  const int nfds = static_cast<int>(sock) + 1;
  return ::select(nfds, for_write ? nullptr : &set, for_write ? &set : nullptr, nullptr, &tv);
}

inline ssize_type socket_send(socket_t sock, const char* data, size_t size) {
#ifdef _WIN32
  return ::send(sock, data, static_cast<int>(size), 0);
#else
  return ::send(sock, data, size, 0);
#endif
}

inline ssize_type socket_recv(socket_t sock, char* data, size_t size) {
#ifdef _WIN32
  return ::recv(sock, data, static_cast<int>(size), 0);
#else
  return ::recv(sock, data, size, 0);
#endif
}

inline void set_socket_options(socket_t sock, int timeout_ms) {
#ifdef _WIN32
  DWORD timeout = static_cast<DWORD>(timeout_ms);
  ::setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, reinterpret_cast<const char*>(&timeout),
               sizeof(timeout));
  ::setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, reinterpret_cast<const char*>(&timeout),
               sizeof(timeout));
  BOOL nodelay = TRUE;
  ::setsockopt(sock, IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char*>(&nodelay),
               sizeof(nodelay));
#else
  timeval tv;
  tv.tv_sec = timeout_ms / 1000;
  tv.tv_usec = (timeout_ms % 1000) * 1000;
  ::setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
  ::setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
  int nodelay = 1;
  ::setsockopt(sock, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));
#endif
}

// Lets a restarted node rebind its port immediately instead of waiting for
// old connections to leave TIME_WAIT.
inline void set_reuse_address(socket_t sock) {
  int one = 1;
#ifdef _WIN32
  ::setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char*>(&one), sizeof(one));
#else
  ::setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
#endif
}

// Accepts a connection and, if asked, reports the caller's "ip:port".
inline socket_t accept_client(socket_t listener, std::string* peer_out) {
  sockaddr_in addr{};
#ifdef _WIN32
  int len = static_cast<int>(sizeof(addr));
#else
  socklen_t len = sizeof(addr);
#endif
  socket_t sock = ::accept(listener, reinterpret_cast<sockaddr*>(&addr), &len);
  if (sock != kInvalidSocket && peer_out != nullptr) {
    char text[64] = {0};
    ::inet_ntop(AF_INET, &addr.sin_addr, text, sizeof(text));
    *peer_out = std::string(text) + ":" + std::to_string(ntohs(addr.sin_port));
  }
  return sock;
}

inline int socket_error_code(socket_t sock) {
  int err = 0;
#ifdef _WIN32
  int len = sizeof(err);
  ::getsockopt(sock, SOL_SOCKET, SO_ERROR, reinterpret_cast<char*>(&err), &len);
#else
  socklen_t len = sizeof(err);
  ::getsockopt(sock, SOL_SOCKET, SO_ERROR, &err, &len);
#endif
  return err;
}

// ---------------------------------------------------------------------------
// Files: binary mode everywhere, plus a durable "write temp then swap" helper.
// ---------------------------------------------------------------------------

inline int open_file_read(const std::string& path) {
#ifdef _WIN32
  return ::_open(path.c_str(), _O_RDONLY | _O_BINARY);
#else
  return ::open(path.c_str(), O_RDONLY);
#endif
}

inline int open_file_write(const std::string& path) {
#ifdef _WIN32
  return ::_open(path.c_str(), _O_WRONLY | _O_CREAT | _O_TRUNC | _O_BINARY,
                 _S_IREAD | _S_IWRITE);
#else
  return ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
#endif
}

inline ssize_type file_read(int fd, char* data, size_t size) {
#ifdef _WIN32
  return ::_read(fd, data, static_cast<unsigned>(size));
#else
  return ::read(fd, data, size);
#endif
}

inline ssize_type file_write(int fd, const char* data, size_t size) {
#ifdef _WIN32
  return ::_write(fd, data, static_cast<unsigned>(size));
#else
  return ::write(fd, data, size);
#endif
}

inline void file_close(int fd) {
#ifdef _WIN32
  ::_close(fd);
#else
  ::close(fd);
#endif
}

// Forces the file's bytes onto the physical disk.
inline bool file_sync(int fd) {
#ifdef _WIN32
  return ::_commit(fd) == 0;
#else
  return ::fsync(fd) == 0;
#endif
}

// Atomically swaps a finished temp file over the real one.
inline bool replace_file(const std::string& from, const std::string& to) {
#ifdef _WIN32
  return ::MoveFileExA(from.c_str(), to.c_str(),
                       MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH) != 0;
#else
  return ::rename(from.c_str(), to.c_str()) == 0;
#endif
}

// On POSIX the rename itself must also be flushed; Windows has no equivalent
// and MOVEFILE_WRITE_THROUGH already covers it.
inline void sync_directory(const std::string& dir) {
#ifdef _WIN32
  (void)dir;
#else
  int fd = ::open(dir.c_str(), O_RDONLY);
  if (fd < 0) return;
  ::fsync(fd);
  ::close(fd);
#endif
}

}  // namespace raft
