#include "storage.h"

#include <cstring>
#include <string>

#include "platform.h"

namespace raft {
namespace {

// v1 files (no snapshot fields) are still read, so an upgraded node keeps its log.
constexpr char kMagicV1[8] = {'R', 'A', 'F', 'T', 'K', 'V', '0', '1'};
constexpr char kMagic[8] = {'R', 'A', 'F', 'T', 'K', 'V', '0', '2'};
constexpr char kSnapMagic[8] = {'R', 'A', 'F', 'T', 'S', 'N', '0', '1'};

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

bool read_file(const std::string& path, std::string& blob) {
  int fd = open_file_read(path);
  if (fd < 0) return false;
  char chunk[8192];
  ssize_type n;
  while ((n = file_read(fd, chunk, sizeof(chunk))) > 0) blob.append(chunk, static_cast<size_t>(n));
  file_close(fd);
  return true;
}

// Temp file, fsync, rename over the real file, then fsync the directory.
bool write_durably(const std::string& path, const std::string& dir, const std::string& blob) {
  const std::string tmp = path + ".tmp";
  int fd = open_file_write(tmp);
  if (fd < 0) return false;
  if (!write_all(fd, blob.data(), blob.size()) || !file_sync(fd)) {
    file_close(fd);
    return false;
  }
  file_close(fd);

  if (!replace_file(tmp, path)) return false;
  sync_directory(dir);
  return true;
}

std::string snapshot_path_for(const std::string& path) {
  const std::string ext = ".bin";
  if (path.size() > ext.size() && path.compare(path.size() - ext.size(), ext.size(), ext) == 0) {
    return path.substr(0, path.size() - ext.size()) + ".snap";
  }
  return path + ".snap";
}

}  // namespace

Storage::Storage(std::string path)
    : path_(std::move(path)), snap_path_(snapshot_path_for(path_)), dir_path_(directory_of(path_)) {}

bool Storage::load(PersistentState& out) {
  std::string blob;
  if (!read_file(path_, blob)) return false;

  Reader reader(blob.data(), blob.size());
  std::string magic;
  if (!reader.bytes(magic, sizeof(kMagic))) return false;
  const bool v1 = std::memcmp(magic.data(), kMagicV1, sizeof(kMagicV1)) == 0;
  if (!v1 && std::memcmp(magic.data(), kMagic, sizeof(kMagic)) != 0) return false;

  PersistentState state;
  uint64_t count = 0;
  if (!reader.pod(state.current_term)) return false;
  if (!reader.pod(state.voted_for)) return false;
  if (!v1) {
    if (!reader.pod(state.snapshot_index)) return false;
    if (!reader.pod(state.snapshot_term)) return false;
  }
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
  append_pod(blob, state.snapshot_index);
  append_pod(blob, state.snapshot_term);
  append_pod(blob, static_cast<uint64_t>(state.log.size()));
  for (const LogEntry& entry : state.log) {
    append_pod(blob, entry.term);
    append_pod(blob, entry.index);
    append_pod(blob, static_cast<uint32_t>(entry.command.size()));
    append_raw(blob, entry.command.data(), entry.command.size());
  }
  return write_durably(path_, dir_path_, blob);
}

bool Storage::load_snapshot(Snapshot& out) {
  std::string blob;
  if (!read_file(snap_path_, blob)) return false;

  Reader reader(blob.data(), blob.size());
  std::string magic;
  if (!reader.bytes(magic, sizeof(kSnapMagic))) return false;
  if (std::memcmp(magic.data(), kSnapMagic, sizeof(kSnapMagic)) != 0) return false;

  Snapshot snapshot;
  uint64_t size = 0;
  if (!reader.pod(snapshot.index)) return false;
  if (!reader.pod(snapshot.term)) return false;
  if (!reader.pod(size)) return false;
  if (!reader.bytes(snapshot.data, static_cast<size_t>(size))) return false;
  out = std::move(snapshot);
  return true;
}

bool Storage::save_snapshot(const Snapshot& snapshot) {
  std::string blob;
  append_raw(blob, kSnapMagic, sizeof(kSnapMagic));
  append_pod(blob, snapshot.index);
  append_pod(blob, snapshot.term);
  append_pod(blob, static_cast<uint64_t>(snapshot.data.size()));
  append_raw(blob, snapshot.data.data(), snapshot.data.size());
  return write_durably(snap_path_, dir_path_, blob);
}

}  // namespace raft
