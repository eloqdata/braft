// Copyright (c) 2015 Baidu.com, Inc. All Rights Reserved
// 
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// 
//     http://www.apache.org/licenses/LICENSE-2.0
// 
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Authors: Wang,Yao(wangyao02@baidu.com)
//          Zhangyi Chen(chenzhangyi01@baidu.com)
//          Xiong,Kai(xiongkai@baidu.com)

#ifndef BRAFT_LOG_H
#define BRAFT_LOG_H

#include <vector>
#include <map>
#include <memory>
#include <string>
#include <butil/memory/ref_counted.h>
#include <butil/atomicops.h>
#include <butil/iobuf.h>
#include <butil/logging.h>
#include "braft/log_entry.h"
#include "braft/storage.h"
#include "braft/util.h"

namespace braft {

class BAIDU_CACHELINE_ALIGNMENT Segment 
        : public butil::RefCountedThreadSafe<Segment> {
public:
    Segment(const std::string& path, const int64_t first_index, int checksum_type)
        : _path(path), _bytes(0), _unsynced_bytes(0),
        _fd(-1), _is_open(true),
        _first_index(first_index), _last_index(first_index - 1),
        _checksum_type(checksum_type)
    {}
    Segment(const std::string& path, const int64_t first_index, const int64_t last_index,
            int checksum_type)
        : _path(path), _bytes(0), _unsynced_bytes(0),
        _fd(-1), _is_open(false),
        _first_index(first_index), _last_index(last_index),
        _checksum_type(checksum_type)
    {}

    struct EntryHeader;

    // create open segment
    int create();

    /**
     * @brief Creates the open segment from a zero-filled, fsynced spare file
     * (--raft_preallocate_segments) instead of an empty one.
     *
     * Appends then overwrite blocks that already exist, so an fdatasync of the
     * segment needs no filesystem metadata update. The spare is renamed to the
     * open segment's name and the directory is synced, so the name is durable
     * before any entry in the file is.
     *
     * @param spare_path The spare file; renamed away on success.
     * @return 0 on success, -1 on failure (the caller then calls create()).
     */
    int create_preallocated(const std::string& spare_path);

    // load open or closed segment
    // open fd, load index, truncate uncompleted entry
    int load(ConfigurationManager* configuration_manager);

    // serialize entry, and append to open segment
    int append(const LogEntry* entry);
    int prepare_data(const LogEntry* entry);

    bool buffer_full() const;
    bool need_flush() const;
    int flush_data();

    // get entry by index
    LogEntry* get(const int64_t index) const;

    // get entry's term by index
    int64_t get_term(const int64_t index) const;

    // close open segment
    int close(bool will_sync = true);

    // sync open segment
    int sync(bool will_sync);

    // unlink segment
    int unlink();

    // truncate segment to last_index_kept
    int truncate(const int64_t last_index_kept);

    bool is_open() const {
        return _is_open;
    }

    int64_t bytes() const {
        return _bytes + _to_write;
    }

    int64_t first_index() const {
        return _first_index;
    }

    int64_t last_index() const {
        return _last_index.load(butil::memory_order_consume);
    }

    std::string file_name();
private:
friend class butil::RefCountedThreadSafe<Segment>;
    ~Segment() {
        if (_fd >= 0) {
            ::close(_fd);
            _fd = -1;
        }
    }

    struct LogMeta {
        off_t offset;
        size_t length;
        int64_t term;
    };

    int _load_entry(off_t offset, EntryHeader *head, butil::IOBuf *body, 
                    size_t size_hint) const;

    /**
     * @brief Whether an entry that fails its checksum was only partly written
     * before a crash.
     *
     * A disk writes a sector completely or not at all, and in a preallocated
     * segment a sector that was never written holds zeros. So the entry is
     * torn if one of its sectors is all zeros. Where the entry covers only
     * part of a sector, a complete entry can have zeros too:
     * - The leading bytes of the term, if the entry starts just before a
     *   sector boundary. They do not count if the previous term has zeros
     *   there as well.
     * - The end of the body, just after a boundary. It counts only if the rest
     *   of the sector is zeros as well.
     *
     * @note Corruption still looks like a torn write if it zeroes a whole
     * sector, or if the damaged entry has a sector of zeros of its own. load()
     * therefore asks only with --raft_preallocate_segments on.
     *
     * @param offset Where the entry starts in the file.
     * @param length The length to check: the whole entry, or only its header.
     * @param prev_term The term of the entry before it, 0 if there is none.
     * @return true if a sector of that range was never written.
     */
    bool _is_torn(off_t offset, size_t length, int64_t prev_term) const;

    /**
     * @brief Whether the file holds only zeros from an offset on, like the
     * unused tail of a preallocated segment.
     * @param offset Where to start.
     * @param file_size The size of the file.
     * @return true if there are only zeros, false also if reading fails.
     */
    bool _is_zero_to_end(off_t offset, off_t file_size) const;

    int _get_meta(int64_t index, LogMeta* meta) const;

    int _truncate_meta_and_get_last(int64_t last);

    std::string _path;
    int64_t _bytes;
    int64_t _unsynced_bytes;
    mutable raft_mutex_t _mutex;
    int _fd;
    bool _is_open;
    /** The file is larger than _bytes, zero-filled past it (preallocated). */
    bool _preallocated{false};
    const int64_t _first_index;
    butil::atomic<int64_t> _last_index;
    int _checksum_type;
    std::vector<std::pair<int64_t/*offset*/, int64_t/*term*/> > _offset_and_term;
    std::vector<std::pair<int64_t/*offset*/, int64_t/*term*/> > _offset_and_term_stashed;

    size_t _to_write{};
    std::vector<butil::IOBuf> _data_list;
    // TODO(zkl): use vector
    butil::IOBuf *_pieces[1024];
};

class SegmentPreallocator;

// LogStorage use segmented append-only file, all data in disk, all index in memory.
// append one log entry, only cause one disk write, every disk write will call fsync().
//
// SegmentLog layout:
//      log_meta: record start_log
//      log_000001-0001000: closed segment
//      log_inprogress_0001001: open segment
class SegmentLogStorage : public LogStorage {
public:
    typedef std::map<int64_t, scoped_refptr<Segment> > SegmentMap;

    // Defined in log.cpp, where SegmentPreallocator is a complete type.
    explicit SegmentLogStorage(const std::string& path, bool enable_sync = true);

    SegmentLogStorage();

    virtual ~SegmentLogStorage();

    // init logstorage, check consistency and integrity
    virtual int init(ConfigurationManager* configuration_manager);

    // first log index in log
    virtual int64_t first_log_index() {
        return _first_log_index.load(butil::memory_order_acquire);
    }

    // last log index in log
    virtual int64_t last_log_index();

    // get logentry by index
    virtual LogEntry* get_entry(const int64_t index);

    // get logentry's term by index
    virtual int64_t get_term(const int64_t index);

    // append entry to log
    int append_entry(const LogEntry* entry);

    // append entries to log and update IOMetric, return success append number
    virtual int append_entries(const std::vector<LogEntry*>& entries, IOMetric* metric);
    virtual int append_entries_in_batch(const std::vector<LogEntry*>& entries, IOMetric* metric);

    // delete logs from storage's head, [1, first_index_kept) will be discarded
    virtual int truncate_prefix(const int64_t first_index_kept);

    // delete uncommitted logs from storage's tail, (last_index_kept, infinity) will be discarded
    virtual int truncate_suffix(const int64_t last_index_kept);

    virtual int reset(const int64_t next_log_index);

    LogStorage* new_instance(const std::string& uri) const;
    
    butil::Status gc_instance(const std::string& uri) const;

    SegmentMap segments() {
        BAIDU_SCOPED_LOCK(_mutex);
        return _segments;
    }

    void list_files(std::vector<std::string>* seg_files);

    void sync();
private:
    scoped_refptr<Segment> open_segment();

    /**
     * @brief Creates the file of a new open segment, from the preallocated
     * spare when one is ready, else empty.
     * @param segment The new open segment.
     * @return 0 on success, -1 on failure.
     */
    int create_segment_file(Segment* segment);

    int save_meta(const int64_t log_index);
    int load_meta();
    int list_segments(bool is_empty);
    int load_segments(ConfigurationManager* configuration_manager);
    int get_segment(int64_t log_index, scoped_refptr<Segment>* ptr);
    void pop_segments(
            int64_t first_index_kept, 
            std::vector<scoped_refptr<Segment> >* poped);
    void pop_segments_from_back(
            const int64_t last_index_kept,
            std::vector<scoped_refptr<Segment> >* popped,
            scoped_refptr<Segment>* last_segment);


    std::string _path;
    butil::atomic<int64_t> _first_log_index;
    butil::atomic<int64_t> _last_log_index;
    raft_mutex_t _mutex;
    SegmentMap _segments;
    scoped_refptr<Segment> _open_segment;
    int _checksum_type;
    bool _enable_sync;
    /** Keeps a spare segment file ready (--raft_preallocate_segments). */
    std::unique_ptr<SegmentPreallocator> _preallocator;
};

}  //  namespace braft

#endif //~BRAFT_LOG_H
