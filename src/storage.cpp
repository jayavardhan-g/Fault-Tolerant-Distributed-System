#include "storage.h"

#include <cstring>
#include <string>

#include "platform.h"

namespace raft {
namespace {

constexpr char kMagic[8] = {'R', 'A', 'F', 'T', 'K', 'V', '0', '1'};

void append_raw(std::string& buf, const void* data, size_t n) {
  buf.append(static_cast<const char*>(data), n);
}

template <typename T>
void append_pod(std::string& buf, T value) {
  append_raw(buf, &value, sizeof(T));
}

class Reader {
 public:
  Reader(const char* data, size_t size) : data_(data), size_(size) {}

  template <typename T>
  bool pod(T& out) {
    if (pos_ + sizeof(T) > size_) return false;
    std::memcpy(&out, data_ + pos_, sizeof(T));
    pos_ += sizeof(T);
    return true;
  }

  bool bytes(std::string& out, size_t n) {
    if (pos_ + n > size_) return false;
    out.assign(data_ + pos_, n);
    pos_ += n;
    return true;
  }

 private:
  const char* data_;
  size_t size_;
  size_t pos_ = 0;
};

std::string directory_of(const std::string& path) {
  auto slash = path.find_last_of("/\\");
  if (slash == std::string::npos) return ".";
  if (slash == 0) return "/";
  return path.substr(0, slash);
}

bool write_all(int fd, const char* data, size_t size) {
  size_t written = 0;
  while (written < size) {
    ssize_type n = file_write(fd, data + written, size - written);
    if (n <= 0) return false;
    written += static_cast<size_t>(n);
  }
  return true;
}

}  // namespace

Storage::Storage(std::string path)
    : path_(std::move(path)), tmp_path_(path_ + ".tmp"), dir_path_(directory_of(path_)) {}

bool Storage::load(PersistentState& out) {
  int fd = open_file_read(path_);
  if (fd < 0) return false;

  std::string blob;
  char chunk[8192];
  ssize_type n;
  while ((n = file_read(fd, chunk, sizeof(chunk))) > 0) blob.append(chunk, static_cast<size_t>(n));
  file_close(fd);

  Reader reader(blob.data(), blob.size());
  std::string magic;
  if (!reader.bytes(magic, sizeof(kMagic))) return false;
  if (std::memcmp(magic.data(), kMagic, sizeof(kMagic)) != 0) return false;

  PersistentState state;
  uint64_t count = 0;
  if (!reader.pod(state.current_term)) return false;
  if (!reader.pod(state.voted_for)) return false;
  if (!reader.pod(count)) return false;

  state.log.reserve(count);
  for (uint64_t i = 0; i < count; ++i) {
    LogEntry entry;
    uint32_t len = 0;
    if (!reader.pod(entry.term)) return false;
    if (!reader.pod(entry.index)) return false;
    if (!reader.pod(len)) return false;
    if (!reader.bytes(entry.command, len)) return false;
    state.log.push_back(std::move(entry));
  }

  out = std::move(state);
  return true;
}

bool Storage::save(const PersistentState& state) {
  std::string blob;
  append_raw(blob, kMagic, sizeof(kMagic));
  append_pod(blob, state.current_term);
  append_pod(blob, state.voted_for);
  append_pod(blob, static_cast<uint64_t>(state.log.size()));
  for (const LogEntry& entry : state.log) {
    append_pod(blob, entry.term);
    append_pod(blob, entry.index);
    append_pod(blob, static_cast<uint32_t>(entry.command.size()));
    append_raw(blob, entry.command.data(), entry.command.size());
  }

  int fd = open_file_write(tmp_path_);
  if (fd < 0) return false;
  if (!write_all(fd, blob.data(), blob.size()) || !file_sync(fd)) {
    file_close(fd);
    return false;
  }
  file_close(fd);

  if (!replace_file(tmp_path_, path_)) return false;
  sync_directory(dir_path_);
  return true;
}

}  // namespace raft
