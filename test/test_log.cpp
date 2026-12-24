// libraft - Quorum-based replication of states across machines.
// Copyright (c) 2015 Baidu.com, Inc. All Rights Reserved

// Author: WangYao (fisherman), wangyao02@baidu.com
// Date: 2015/10/08 17:00:05

#include <gtest/gtest.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <sys/syscall.h>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <vector>
#include <butil/atomicops.h>
#include <butil/file_util.h>
#include <butil/files/file_path.h>
#include <butil/files/file_enumerator.h>
#include <butil/files/dir_reader_posix.h>
#include <butil/string_printf.h>
#include <butil/logging.h>
#include "braft/util.h"
#include "braft/log.h"
#include "braft/storage.h"

namespace braft {
DECLARE_bool(raft_trace_append_entry_latency);
DECLARE_bool(raft_preallocate_segments);
DECLARE_int32(raft_max_segment_size);
}

class LogStorageTest : public testing::Test {
protected:
    void SetUp() {
        braft::FLAGS_raft_sync = false;
        GFLAGS_NS::SetCommandLineOption("minloglevel", "3");
    }
    void TearDown() {}
};

TEST_F(LogStorageTest, open_segment) {
    // open segment operation
    ::system("mkdir data/");
    braft::Segment* seg1 = new braft::Segment("./data", 1L, 0);

    // not open
    braft::LogEntry* entry = seg1->get(1);
    ASSERT_TRUE(entry == NULL);

    // create and open
    ASSERT_EQ(0, seg1->create());
    ASSERT_TRUE(seg1->is_open());

    // append entry
    for (int i = 0; i < 10; i++) {
        braft::LogEntry* entry = new braft::LogEntry();
        entry->AddRef();
        entry->type = braft::ENTRY_TYPE_DATA;
        entry->id.term = 1;
        entry->id.index = i + 1;

        char data_buf[128];
        snprintf(data_buf, sizeof(data_buf), "hello, world: %d", i + 1);
        entry->data.append(data_buf);

        ASSERT_EQ(0, seg1->append(entry));

        entry->Release();
    }

    // read entry
    for (int i = 0; i < 10; i++) {
        int64_t term = seg1->get_term(i+1);
        ASSERT_EQ(term, 1);

        braft::LogEntry* entry = seg1->get(i+1);
        ASSERT_EQ(entry->id.term, 1);
        ASSERT_EQ(entry->type, braft::ENTRY_TYPE_DATA);
        ASSERT_EQ(entry->id.index, i+1);

        char data_buf[128];
        snprintf(data_buf, sizeof(data_buf), "hello, world: %d", i + 1);
        ASSERT_EQ(data_buf, entry->data.to_string());
        entry->Release();
    }
    {
        braft::LogEntry* entry = seg1->get(0);
        ASSERT_TRUE(entry == NULL);
        entry = seg1->get(11);
        ASSERT_TRUE(entry == NULL);
    }

    braft::ConfigurationManager* configuration_manager = new braft::ConfigurationManager;
    // load open segment
    braft::Segment* seg2 = new braft::Segment("./data", 1, 0);
    ASSERT_EQ(0, seg2->load(configuration_manager));

    for (int i = 0; i < 10; i++) {
        braft::LogEntry* entry = seg2->get(i+1);
        ASSERT_EQ(entry->id.term, 1);
        ASSERT_EQ(entry->type, braft::ENTRY_TYPE_DATA);
        ASSERT_EQ(entry->id.index, i+1);

        char data_buf[128];
        snprintf(data_buf, sizeof(data_buf), "hello, world: %d", i + 1);
        ASSERT_EQ(data_buf, entry->data.to_string());
        entry->Release();
    }
    {
        braft::LogEntry* entry = seg2->get(0);
        ASSERT_TRUE(entry == NULL);
        entry = seg2->get(11);
        ASSERT_TRUE(entry == NULL);
    }
    delete seg2;

    // truncate and read
    ASSERT_EQ(0, seg1->truncate(5));
    for (int i = 0; i < 5; i++) {
        braft::LogEntry* entry = new braft::LogEntry();
        entry->type = braft::ENTRY_TYPE_DATA;
        entry->id.term = 1;
        entry->id.index = i + 6;

        char data_buf[128];
        snprintf(data_buf, sizeof(data_buf), "HELLO, WORLD: %d", i + 6);
        entry->data.append(data_buf); 

        ASSERT_EQ(0, seg1->append(entry));

        entry->Release();
    }
    for (int i = 0; i < 10; i++) {
        braft::LogEntry* entry = seg1->get(i+1);
        ASSERT_EQ(entry->id.term, 1);
        ASSERT_EQ(entry->type, braft::ENTRY_TYPE_DATA);
        ASSERT_EQ(entry->id.index, i+1);

        char data_buf[128];
        if (i < 5) {
            snprintf(data_buf, sizeof(data_buf), "hello, world: %d", i + 1);
        } else {
            snprintf(data_buf, sizeof(data_buf), "HELLO, WORLD: %d", i + 1);
        }
        ASSERT_EQ(data_buf, entry->data.to_string());
        entry->Release();
    }

    ASSERT_EQ(0, seg1->close());
    ASSERT_FALSE(seg1->is_open());
    ASSERT_EQ(0, seg1->unlink());

    delete configuration_manager;
}

TEST_F(LogStorageTest, closed_segment) {
    // open segment operation
    braft::Segment* seg1 = new braft::Segment("./data", 1L, 0);
    ASSERT_EQ(0, seg1->create());
    ASSERT_TRUE(seg1->is_open());
    // append entry
    for (int i = 0; i < 10; i++) {
        braft::LogEntry* entry = new braft::LogEntry();
        entry->type = braft::ENTRY_TYPE_DATA;
        entry->id.term = 1;
        entry->id.index = i + 1;

        char data_buf[128];
        snprintf(data_buf, sizeof(data_buf), "hello, world: %d", i + 1);
        entry->data.append(data_buf);

        ASSERT_EQ(0, seg1->append(entry));

        entry->Release();
    }
    seg1->close();

    // read entry
    for (int i = 0; i < 10; i++) {
        braft::LogEntry* entry = seg1->get(i+1);
        ASSERT_EQ(entry->id.term, 1);
        ASSERT_EQ(entry->type, braft::ENTRY_TYPE_DATA);
        ASSERT_EQ(entry->id.index, i+1);

        char data_buf[128];
        snprintf(data_buf, sizeof(data_buf), "hello, world: %d", i + 1);
        ASSERT_EQ(data_buf, entry->data.to_string());
        entry->Release();
    }
    {
        braft::LogEntry* entry = seg1->get(0);
        ASSERT_TRUE(entry == NULL);
        entry = seg1->get(11);
        ASSERT_TRUE(entry == NULL);
    }

    braft::ConfigurationManager* configuration_manager = new braft::ConfigurationManager;
    // load open segment
    braft::Segment* seg2 = new braft::Segment("./data", 1, 10, 0);
    ASSERT_EQ(0, seg2->load(configuration_manager));

    for (int i = 0; i < 10; i++) {
        braft::LogEntry* entry = seg2->get(i+1);
        ASSERT_EQ(entry->id.term, 1);
        ASSERT_EQ(entry->type, braft::ENTRY_TYPE_DATA);
        ASSERT_EQ(entry->id.index, i+1);

        char data_buf[128];
        snprintf(data_buf, sizeof(data_buf), "hello, world: %d", i + 1);
        ASSERT_EQ(data_buf, entry->data.to_string());
        entry->Release();
    }
    {
        braft::LogEntry* entry = seg2->get(0);
        ASSERT_TRUE(entry == NULL);
        entry = seg2->get(11);
        ASSERT_TRUE(entry == NULL);
    }
    delete seg2;

    // truncate and read
    ASSERT_EQ(0, seg1->truncate(5));
    for (int i = 0; i < 5; i++) {
        braft::LogEntry* entry = new braft::LogEntry();
        entry->type = braft::ENTRY_TYPE_DATA;
        entry->id.term = 1;
        entry->id.index = i + 6;

        char data_buf[128];
        snprintf(data_buf, sizeof(data_buf), "HELLO, WORLD: %d", i + 6);
        entry->data.append(data_buf);

        // become open segment again
        ASSERT_EQ(0, seg1->append(entry));

        entry->Release();
    }
    for (int i = 0; i < 10; i++) {
        braft::LogEntry* entry = seg1->get(i+1);
        char data_buf[128];
        if (i < 5) {
            snprintf(data_buf, sizeof(data_buf), "hello, world: %d", i + 1);
        } else {
            snprintf(data_buf, sizeof(data_buf), "HELLO, WORLD: %d", i + 1);
        }
        ASSERT_EQ(entry->id.term, 1);
        ASSERT_EQ(entry->type, braft::ENTRY_TYPE_DATA);
        ASSERT_EQ(entry->id.index, i+1);
        ASSERT_EQ(data_buf, entry->data.to_string());
        entry->Release();
    }

    ASSERT_EQ(0, seg1->unlink());

    delete configuration_manager;
}

TEST_F(LogStorageTest, multi_segment_and_segment_logstorage) {
    ::system("rm -rf data");
    braft::SegmentLogStorage* storage = new braft::SegmentLogStorage("./data");

    // init
    ASSERT_EQ(0, storage->init(new braft::ConfigurationManager()));
    ASSERT_EQ(1, storage->first_log_index());
    ASSERT_EQ(0, storage->last_log_index());

    // append entry
    for (int i = 0; i < 100000; i++) {
        std::vector<braft::LogEntry*> entries;
        for (int j = 0; j < 5; j++) {
            int64_t index = 5*i + j + 1;
            braft::LogEntry* entry = new braft::LogEntry();
            entry->type = braft::ENTRY_TYPE_DATA;
            entry->id.term = 1;
            entry->id.index = index;

            char data_buf[128];
            snprintf(data_buf, sizeof(data_buf), "hello, world: %" PRId64, index);
            entry->data.append(data_buf);
            entries.push_back(entry);
        }

        ASSERT_EQ(5, storage->append_entries(entries, NULL));

        for (size_t j = 0; j < entries.size(); j++) {
            entries[j]->Release();
        }
    }

    // read entry
    for (int i = 0; i < 500000; i++) {
        int64_t index = i + 1;
        braft::LogEntry* entry = storage->get_entry(index);
        ASSERT_EQ(entry->id.term, 1);
        ASSERT_EQ(entry->type, braft::ENTRY_TYPE_DATA);
        ASSERT_EQ(entry->id.index, index);

        char data_buf[128];
        snprintf(data_buf, sizeof(data_buf), "hello, world: %" PRId64, index);
        ASSERT_EQ(data_buf, entry->data.to_string());
        entry->Release();
    }

    ASSERT_EQ(storage->first_log_index(), 1);
    ASSERT_EQ(storage->last_log_index(), 500000);
    // truncate prefix
    ASSERT_EQ(0, storage->truncate_prefix(10001));
    ASSERT_EQ(storage->first_log_index(), 10001);
    ASSERT_EQ(storage->last_log_index(), 500000);

    // boundary truncate prefix
    {
        braft::SegmentLogStorage::SegmentMap segments1 = storage->segments();
        size_t old_segment_num = segments1.size();
        braft::Segment* first_seg = segments1.begin()->second.get();

        ASSERT_EQ(0, storage->truncate_prefix(first_seg->last_index()));
        braft::SegmentLogStorage::SegmentMap segments2 = storage->segments();
        ASSERT_EQ(old_segment_num, segments2.size());

        ASSERT_EQ(0, storage->truncate_prefix(first_seg->last_index() + 1));
        braft::SegmentLogStorage::SegmentMap segments3 = storage->segments();
        ASSERT_EQ(old_segment_num - 1, segments3.size());
    }

    ASSERT_EQ(0, storage->truncate_prefix(250001));
    ASSERT_EQ(storage->first_log_index(), 250001);
    ASSERT_EQ(storage->last_log_index(), 500000);
    for (int i = 250001; i <= 500000; i++) {
        int64_t index = i;
        braft::LogEntry* entry = storage->get_entry(index);
        ASSERT_EQ(entry->id.term, 1);
        ASSERT_EQ(entry->type, braft::ENTRY_TYPE_DATA);
        ASSERT_EQ(entry->id.index, index);

        char data_buf[128];
        snprintf(data_buf, sizeof(data_buf), "hello, world: %" PRId64, index);
        ASSERT_EQ(data_buf, entry->data.to_string());
        entry->Release();
    }

    // append
    for (int i = 100000; i < 200000; i++) {
        std::vector<braft::LogEntry*> entries;
        for (int j = 0; j < 5; j++) {
            int64_t index = 5*i + j + 1;
            braft::LogEntry* entry = new braft::LogEntry();
            entry->type = braft::ENTRY_TYPE_DATA;
            entry->id.term = 1;
            entry->id.index = index;

            char data_buf[128];
            snprintf(data_buf, sizeof(data_buf), "hello, world: %" PRId64, index);
            entry->data.append(data_buf);
            entries.push_back(entry);
        }

        ASSERT_EQ(5, storage->append_entries(entries, NULL));

        for (size_t j = 0; j < entries.size(); j++) {
            entries[j]->Release();
        }
    }

    // truncate suffix
    ASSERT_EQ(250001, storage->first_log_index());
    ASSERT_EQ(1000000, storage->last_log_index());
    ASSERT_EQ(0, storage->truncate_suffix(750000));
    ASSERT_EQ(250001, storage->first_log_index());
    ASSERT_EQ(750000, storage->last_log_index());

    // boundary truncate suffix
    {
        braft::SegmentLogStorage::SegmentMap segments1 = storage->segments();
        braft::Segment* first_seg = segments1.begin()->second.get();
        if (segments1.size() > 1) {
            storage->truncate_suffix(first_seg->last_index() + 1);
        }
        braft::SegmentLogStorage::SegmentMap segments2 = storage->segments();
        ASSERT_EQ(1ul, segments2.size());
        ASSERT_EQ(storage->last_log_index(), first_seg->last_index() + 1);
        storage->truncate_suffix(first_seg->last_index());
        braft::SegmentLogStorage::SegmentMap segments3 = storage->segments();
        ASSERT_EQ(1ul, segments3.size());
        ASSERT_EQ(storage->last_log_index(), first_seg->last_index());
    }

    // read
    for (int i = 250001; i <= storage->last_log_index(); i++) {
        int64_t index = i;
        braft::LogEntry* entry = storage->get_entry(index);
        ASSERT_EQ(entry->id.term, 1);
        ASSERT_EQ(entry->type, braft::ENTRY_TYPE_DATA);
        ASSERT_EQ(entry->id.index, index);

        char data_buf[128];
        snprintf(data_buf, sizeof(data_buf), "hello, world: %" PRId64, index);
        ASSERT_EQ(data_buf, entry->data.to_string());
        entry->Release();
    }

    delete storage;

    // re load
    ::system("rm -rf data/log_meta");
    braft::SegmentLogStorage* storage2 = new braft::SegmentLogStorage("./data");
    ASSERT_EQ(0, storage2->init(new braft::ConfigurationManager()));
    ASSERT_EQ(1, storage2->first_log_index());
    ASSERT_EQ(0, storage2->last_log_index());
    delete storage2;
}

TEST_F(LogStorageTest, append_close_load_append) {
    ::system("rm -rf data");
    braft::LogStorage* storage = new braft::SegmentLogStorage("./data");
    braft::ConfigurationManager* configuration_manager = new braft::ConfigurationManager;
    ASSERT_EQ(0, storage->init(configuration_manager));

    // append entry
    for (int i = 0; i < 100000; i++) {
        std::vector<braft::LogEntry*> entries;
        for (int j = 0; j < 5; j++) {
            int64_t index = 5*i + j + 1;
            braft::LogEntry* entry = new braft::LogEntry();
            entry->type = braft::ENTRY_TYPE_DATA;
            entry->id.term = 1;
            entry->id.index = index;

            char data_buf[128];
            snprintf(data_buf, sizeof(data_buf), "hello, world: %" PRId64, index);
            entry->data.append(data_buf);
            entries.push_back(entry);
        }

        ASSERT_EQ(5, storage->append_entries(entries, NULL));

        for (size_t j = 0; j < entries.size(); j++) {
            delete entries[j];
        }
    }

    delete storage;
    delete configuration_manager;

    // reinit 
    storage = new braft::SegmentLogStorage("./data");
    configuration_manager = new braft::ConfigurationManager;
    ASSERT_EQ(0, storage->init(configuration_manager));

    // append entry
    for (int i = 100000; i < 200000; i++) {
        std::vector<braft::LogEntry*> entries;
        for (int j = 0; j < 5; j++) {
            int64_t index = 5*i + j + 1;
            braft::LogEntry* entry = new braft::LogEntry();
            entry->type = braft::ENTRY_TYPE_DATA;
            entry->id.term = 2;
            entry->id.index = index;

            char data_buf[128];
            snprintf(data_buf, sizeof(data_buf), "hello, world: %" PRId64, index);
            entry->data.append(data_buf);
            entries.push_back(entry);
        }

        ASSERT_EQ(5, storage->append_entries(entries, NULL));

        for (size_t j = 0; j < entries.size(); j++) {
            delete entries[j];
        }
    }

    // check and read
    ASSERT_EQ(storage->first_log_index(), 1);
    ASSERT_EQ(storage->last_log_index(), 200000*5);

    for (int i = 0; i < 200000*5; i++) {
        int64_t index = i + 1;
        braft::LogEntry* entry = storage->get_entry(index);
        if (i < 100000*5) {
            ASSERT_EQ(entry->id.term, 1);
        } else {
            ASSERT_EQ(entry->id.term, 2);
        }
        ASSERT_EQ(entry->type, braft::ENTRY_TYPE_DATA);
        ASSERT_EQ(entry->id.index, index);

        char data_buf[128];
        snprintf(data_buf, sizeof(data_buf), "hello, world: %" PRId64, index);
        ASSERT_EQ(data_buf, entry->data.to_string());
        entry->Release();
    }

    delete storage;
    delete configuration_manager;
}

ssize_t file_size(const char* filename) {
    struct stat st;
    stat(filename, &st);
    return st.st_size;
}

int truncate_uninterrupted(const char* filename, off_t length) {
    int rc = 0;
    do {
        rc = truncate(filename, length);
    } while (rc == -1 && errno == EINTR);
    return rc;
}

TEST_F(LogStorageTest, data_lost) {
    ::system("rm -rf data");
    braft::LogStorage* storage = new braft::SegmentLogStorage("./data");
    braft::ConfigurationManager* configuration_manager = new braft::ConfigurationManager;
    ASSERT_EQ(0, storage->init(configuration_manager));

    // append entry
    for (int i = 0; i < 100000; i++) {
        std::vector<braft::LogEntry*> entries;
        for (int j = 0; j < 5; j++) {
            int64_t index = 5*i + j + 1;
            braft::LogEntry* entry = new braft::LogEntry();
            entry->type = braft::ENTRY_TYPE_DATA;
            entry->id.term = 1;
            entry->id.index = index;

            char data_buf[128];
            snprintf(data_buf, sizeof(data_buf), "hello, world: %ld", index);
            entry->data.append(data_buf);
            entries.push_back(entry);
        }

        ASSERT_EQ(5, storage->append_entries(entries, NULL));

        for (size_t j = 0; j < entries.size(); j++) {
            delete entries[j];
        }
    }

    delete storage;
    delete configuration_manager;

    // reinit 
    storage = new braft::SegmentLogStorage("./data");
    configuration_manager = new braft::ConfigurationManager;
    ASSERT_EQ(0, storage->init(configuration_manager));

    ASSERT_EQ(storage->first_log_index(), 1);
    ASSERT_EQ(storage->last_log_index(), 100000*5);

    delete storage;
    delete configuration_manager;

    // last segment lost data
    butil::DirReaderPosix dir_reader1("./data");
    ASSERT_TRUE(dir_reader1.IsValid());
    while (dir_reader1.Next()) {
        int64_t first_index = 0;
        int match = sscanf(dir_reader1.name(), "log_inprogress_%020ld", 
                           &first_index);
        std::string path;
        butil::string_appendf(&path, "./data/%s", dir_reader1.name());
        if (match == 1) {
            ASSERT_EQ(truncate_uninterrupted(path.c_str(), file_size(path.c_str()) - 1), 0);
        }
    }

    storage = new braft::SegmentLogStorage("./data");
    configuration_manager = new braft::ConfigurationManager;
    ASSERT_EQ(0, storage->init(configuration_manager));

    ASSERT_EQ(storage->first_log_index(), 1);
    ASSERT_EQ(storage->last_log_index(), 100000*5 - 1);

    delete storage;
    delete configuration_manager;

    // middle segment lost data
    butil::DirReaderPosix dir_reader2("./data");
    ASSERT_TRUE(dir_reader2.IsValid());
    while (dir_reader2.Next()) {
        int64_t first_index = 0;
        int64_t last_index = 0;
        int match = sscanf(dir_reader2.name(), "log_%020ld_%020ld", 
                           &first_index, &last_index);
        std::string path;
        butil::string_appendf(&path, "./data/%s", dir_reader2.name());
        if (match == 2) {
            ASSERT_EQ(truncate_uninterrupted(path.c_str(), file_size(path.c_str()) - 1), 0);
        }
    }

    storage = new braft::SegmentLogStorage("./data");
    configuration_manager = new braft::ConfigurationManager;
    ASSERT_NE(0, storage->init(configuration_manager));

    delete storage;
    delete configuration_manager;
}

TEST_F(LogStorageTest, full_segment_has_garbage) {
    ::system("rm -rf data");
    braft::LogStorage* storage = new braft::SegmentLogStorage("./data");
    braft::ConfigurationManager* configuration_manager = new braft::ConfigurationManager;
    ASSERT_EQ(0, storage->init(configuration_manager));

    // append entry
    for (int i = 0; i < 100000; i++) {
        std::vector<braft::LogEntry*> entries;
        for (int j = 0; j < 5; j++) {
            int64_t index = 5*i + j + 1;
            braft::LogEntry* entry = new braft::LogEntry();
            entry->type = braft::ENTRY_TYPE_DATA;
            entry->id.term = 1;
            entry->id.index = index;

            char data_buf[128];
            snprintf(data_buf, sizeof(data_buf), "hello, world: %ld", index);
            entry->data.append(data_buf);
            entries.push_back(entry);
        }

        ASSERT_EQ(5, storage->append_entries(entries, NULL));

        for (size_t j = 0; j < entries.size(); j++) {
            delete entries[j];
        }
    }

    delete storage;
    delete configuration_manager;

    // generate garbage entries
    butil::DirReaderPosix dir_reader("./data");
    std::string first_segment;
    std::string second_segment;
    while (dir_reader.IsValid()) {
        dir_reader.Next();
        int64_t first_index = 0;
        int64_t last_index = 0;
        int match = sscanf(dir_reader.name(), "log_%020ld_%020ld", 
                           &first_index, &last_index);
        if (match != 2) {
            continue;
        }
        if (first_segment.empty()) {
            butil::string_appendf(&first_segment, "./data/%s", dir_reader.name());
        } else {
            butil::string_appendf(&second_segment, "./data/%s", dir_reader.name());
            break;
        }
    }

    int fd1 = open(first_segment.c_str(), O_RDWR);
    int fd2 = open(second_segment.c_str(), O_RDWR);
    int off1 = 0;
    int off2 = 0;
    ASSERT_TRUE(fd1 >= 0);
    ASSERT_TRUE(fd2 >= 0);
    struct stat st_buf;
    ASSERT_EQ(fstat(fd1, &st_buf), 0);
    off1 = st_buf.st_size;
    for (;;) {
        butil::IOPortal buf;
        ssize_t ret = braft::file_pread(&buf, fd2, off2, 8192);
        ASSERT_TRUE(ret >= 0);
        if (ret == 0) {
            break;
        }
        ASSERT_EQ(buf.size(), braft::file_pwrite(buf, fd1, off1));
        off1 += buf.size();
        off2 += buf.size();
    }
    close(fd1);
    close(fd2);

    storage = new braft::SegmentLogStorage("./data");
    configuration_manager = new braft::ConfigurationManager;
    ASSERT_NE(0, storage->init(configuration_manager));
}

TEST_F(LogStorageTest, append_read_badcase) {
    ::system("rm -rf data");
    braft::LogStorage* storage = new braft::SegmentLogStorage("./data");
    braft::ConfigurationManager* configuration_manager = new braft::ConfigurationManager;
    ASSERT_EQ(0, storage->init(configuration_manager));

    // append entry
    for (int i = 0; i < 100000; i++) {
        std::vector<braft::LogEntry*> entries;
        for (int j = 0; j < 5; j++) {
            int64_t index = 5*i + j + 1;
            braft::LogEntry* entry = new braft::LogEntry();
            entry->type = braft::ENTRY_TYPE_DATA;
            entry->id.term = 1;
            entry->id.index = index;

            char data_buf[128];
            snprintf(data_buf, sizeof(data_buf), "hello, world: %" PRId64, index);
            entry->data.append(data_buf);
            entries.push_back(entry);
        }

        ASSERT_EQ(5, storage->append_entries(entries, NULL));

        for (size_t j = 0; j < entries.size(); j++) {
            delete entries[j];
        }
    }

    // check and read
    ASSERT_EQ(storage->first_log_index(), 1);
    ASSERT_EQ(storage->last_log_index(), 100000*5);

    delete storage;
    delete configuration_manager;

    // make file unwrite
    butil::FileEnumerator dir1(butil::FilePath("./data"), false, 
                              butil::FileEnumerator::FILES 
                              | butil::FileEnumerator::DIRECTORIES);
    for (butil::FilePath sub_path = dir1.Next(); !sub_path.empty(); sub_path = dir1.Next()) {
        butil::File::Info info;
        butil::GetFileInfo(sub_path, &info);
        if (!info.is_directory) {
            chmod(sub_path.value().c_str(), 0444);
        }
    }

    // reinit failed, because load open no permission
    storage = new braft::SegmentLogStorage("./data");
    configuration_manager = new braft::ConfigurationManager;
    ASSERT_NE(0, storage->init(configuration_manager));
    delete storage;
    delete configuration_manager;

    butil::FileEnumerator dir2(butil::FilePath("./data"), false, 
                              butil::FileEnumerator::FILES 
                              | butil::FileEnumerator::DIRECTORIES);
    for (butil::FilePath sub_path = dir2.Next(); !sub_path.empty(); sub_path = dir2.Next()) {
        butil::File::Info info;
        butil::GetFileInfo(sub_path, &info);
        if (!info.is_directory) {
            chmod(sub_path.value().c_str(), 0644);
        }
    }

    // reinit success
    storage = new braft::SegmentLogStorage("./data");
    configuration_manager = new braft::ConfigurationManager;
    ASSERT_EQ(0, storage->init(configuration_manager));

    // make file chaos
    butil::FileEnumerator dir3(butil::FilePath("./data"), false, 
                              butil::FileEnumerator::FILES 
                              | butil::FileEnumerator::DIRECTORIES);
    for (butil::FilePath sub_path = dir3.Next(); !sub_path.empty(); sub_path = dir3.Next()) {
        butil::File::Info info;
        butil::GetFileInfo(sub_path, &info);
        if (!info.is_directory) {
            chmod(sub_path.value().c_str(), 0644);

            int fd = ::open(sub_path.value().c_str(), O_RDWR, 0644);
            int64_t off = rand() % info.size;
            int64_t len = rand() % (info.size - off);
            if (len > 4096) {
                len = 4096;
            }
            char data[4096] = {0};
            ::pwrite(fd, data, len, off);
            ::close(fd);
        }
    }

    // read will fail
    for (int i = 0; i < 100000*5; i++) {
        int64_t index = i + 1;
        braft::LogEntry* entry = storage->get_entry(index);
        if (entry) {
            entry->Release();
        }
    }

    delete storage;
    delete configuration_manager;
}

TEST_F(LogStorageTest, configuration) {
    ::system("rm -rf data");
    braft::SegmentLogStorage* storage = new braft::SegmentLogStorage("./data");
    braft::ConfigurationManager* configuration_manager = new braft::ConfigurationManager;
    ASSERT_EQ(0, storage->init(configuration_manager));

    {
        braft::LogEntry entry;
        entry.type = braft::ENTRY_TYPE_NO_OP;
        entry.id.term = 1;
        entry.id.index = 1;

        ASSERT_EQ(0, storage->append_entry(&entry));
    }

    // add peer
    {
        braft::LogEntry entry;
        entry.type = braft::ENTRY_TYPE_CONFIGURATION;
        entry.id.term = 1;
        entry.id.index = 2;
        entry.peers = new std::vector<braft::PeerId>;
        entry.peers->push_back(braft::PeerId("1.1.1.1:1000:0"));
        entry.peers->push_back(braft::PeerId("1.1.1.1:2000:0"));
        entry.peers->push_back(braft::PeerId("1.1.1.1:3000:0"));
        storage->append_entry(&entry);
    }

    // append entry
    for (int i = 0; i < 100000; i++) {
        std::vector<braft::LogEntry*> entries;
        for (int j = 0; j < 5; j++) {
            int64_t index = 3 + i*5+j;
            braft::LogEntry* entry = new braft::LogEntry();
            entry->type = braft::ENTRY_TYPE_DATA;
            entry->id.term = 1;
            entry->id.index = index;

            char data_buf[128];
            snprintf(data_buf, sizeof(data_buf), "hello, world: %" PRId64, index);
            entry->data.append(data_buf);
            entries.push_back(entry);
        }
        ASSERT_EQ(5, storage->append_entries(entries, NULL));

        for (size_t j = 0; j < entries.size(); j++) {
            delete entries[j];
        }
    }

    // remove peer
    {
        int64_t index = 2 + 100000*5 + 1;
        braft::LogEntry entry;
        entry.type = braft::ENTRY_TYPE_CONFIGURATION;
        entry.id.term = 1;
        entry.id.index = index;
        entry.peers = new std::vector<braft::PeerId>;
        entry.peers->push_back(braft::PeerId("1.1.1.1:1000:0"));
        entry.peers->push_back(braft::PeerId("1.1.1.1:2000:0"));
        storage->append_entry(&entry);
    }

    delete storage;

    braft::SegmentLogStorage* storage2 = new braft::SegmentLogStorage("./data");
    ASSERT_EQ(0, storage2->init(configuration_manager));

    braft::ConfigurationEntry pair;
    configuration_manager->get(2 + 100000*5, &pair);
    ASSERT_EQ(2, pair.id.index);
    LOG(INFO) << pair.conf;

    configuration_manager->get(2 + 100000*5 + 1, &pair);
    ASSERT_EQ(2+100000*5+1, pair.id.index);
    LOG(INFO) << pair.conf;

    storage2->truncate_suffix(400000);
    configuration_manager->get(400000, &pair);
    ASSERT_EQ(2, pair.id.index);

    storage2->truncate_prefix(2);
    configuration_manager->get(400000, &pair);
    ASSERT_EQ(2, pair.id.index);

    delete storage2;
}

butil::atomic<int> g_first_read_index(0); 
butil::atomic<int> g_last_read_index(0);
bool g_stop = false;

void* read_thread_routine(void* arg) {
    braft::SegmentLogStorage* storage = (braft::SegmentLogStorage*)arg;
    while (!g_stop) {
        int a = g_first_read_index.load(butil::memory_order_relaxed);
        int b = g_last_read_index.load(butil::memory_order_relaxed);
        EXPECT_LE(a, b);
        int index = butil::fast_rand_in(a, b);
        braft::LogEntry* entry = storage->get_entry(index);
        if (entry != NULL) {
            std::string expect;
            butil::string_printf(&expect, "hello_%d", index);
            EXPECT_EQ(expect, entry->data.to_string());
            entry->Release();
        } else {
            EXPECT_LT(index, storage->first_log_index()) 
                    << "first_read_index=" << g_first_read_index.load()
                    << " last_read_index=" << g_last_read_index.load()
                    << " a=" << a << " b=" << b;
            g_stop = true;
            return NULL;
        }
    }
    return NULL;
}

void* write_thread_routine(void* arg) {
    braft::SegmentLogStorage* storage = (braft::SegmentLogStorage*)arg;
    // Write operation distribution: 
    //  - 10% truncate_prefix
    //  - 10% truncate_suffix,
    //  - 30% increase last_read_index (which stands for commitment in the real
    // world), 
    //  - 50% append new entry
    int next_log_index = storage->last_log_index() + 1;
    while (!g_stop) {
        const int r = butil::fast_rand_in(0, 9);
        if (r < 1) {  // truncate_prefix
            int truncate_index = butil::fast_rand_in(
                    g_first_read_index.load(butil::memory_order_relaxed), 
                    g_last_read_index.load(butil::memory_order_relaxed));
            EXPECT_EQ(0, storage->truncate_prefix(truncate_index));
            g_first_read_index.store(truncate_index, butil::memory_order_relaxed);
        } else if (r < 2) {  // truncate suffix
            int truncate_index = butil::fast_rand_in(
                    g_last_read_index.load(butil::memory_order_relaxed),
                    next_log_index - 1);
            EXPECT_EQ(0, storage->truncate_suffix(truncate_index));
            next_log_index = truncate_index + 1;
        } else if (r < 5) { // increase last_read_index which cannot be truncate
            int next_read_index = butil::fast_rand_in(
                    g_last_read_index.load(butil::memory_order_relaxed),
                    next_log_index - 1);
            g_last_read_index.store(next_read_index, butil::memory_order_relaxed);
        } else  {  // Append entry
            braft::LogEntry* entry = new braft::LogEntry;
            entry->type = braft::ENTRY_TYPE_DATA;
            entry->id.index = next_log_index;
            std::string data;
            butil::string_printf(&data, "hello_%d", next_log_index);
            entry->data.append(data);
            ++next_log_index;
            EXPECT_EQ(0, storage->append_entry(entry));
            entry->Release();
        }
    }
    return NULL;
}

namespace braft {
DECLARE_int32(raft_max_segment_size);
}

TEST_F(LogStorageTest, multi_read_single_modify_thread_safe) {
    int32_t saved_max_segment_size = braft::FLAGS_raft_max_segment_size;
    braft::FLAGS_raft_max_segment_size = 1024;
    system("rm -rf ./data");
    braft::SegmentLogStorage* storage = new braft::SegmentLogStorage("./data");
    braft::ConfigurationManager* configuration_manager = new braft::ConfigurationManager;
    ASSERT_EQ(0, storage->init(configuration_manager));
    const int N = 10000;
    for (int i = 1; i <= N; ++i) {
        braft::LogEntry* entry = new braft::LogEntry;
        entry->type = braft::ENTRY_TYPE_DATA;
        entry->id.index = i;
        std::string data;
        butil::string_printf(&data, "hello_%d", i);
        entry->data.append(data);
        ASSERT_EQ(0, storage->append_entry(entry));
        entry->Release();
    }
    ASSERT_EQ(N, storage->last_log_index());
    g_stop = false;
    g_first_read_index.store(1);
    g_last_read_index.store(N);
    bthread_t read_thread[8];
    for (size_t i = 0; i < ARRAY_SIZE(read_thread); ++i) {
        ASSERT_EQ(0, bthread_start_urgent(&read_thread[i], NULL, 
                                   read_thread_routine, storage));
    }
    bthread_t write_thread;
    ASSERT_EQ(0, bthread_start_urgent(&write_thread, NULL,
                                      write_thread_routine, storage));
    ::usleep(5 * 1000 * 1000);
    g_stop = true;
    for (size_t i = 0; i < ARRAY_SIZE(read_thread); ++i) {
        bthread_join(read_thread[i], NULL);
    }
    bthread_join(write_thread, NULL);

    delete configuration_manager;
    delete storage;
    braft::FLAGS_raft_max_segment_size = saved_max_segment_size;
}

TEST_F(LogStorageTest, max_segment_size_illegal) {
    int32_t saved_max_segment_size = braft::FLAGS_raft_max_segment_size;
    braft::FLAGS_raft_max_segment_size = -1;
    system("rm -rf ./data");
    braft::SegmentLogStorage* storage = new braft::SegmentLogStorage("./data");
    braft::ConfigurationManager* configuration_manager = new braft::ConfigurationManager;
    ASSERT_EQ(-1, storage->init(configuration_manager));
    delete configuration_manager;
    delete storage;
    braft::FLAGS_raft_max_segment_size = saved_max_segment_size;
}

TEST_F(LogStorageTest, large_entry) {
    system("rm -rf ./data");
    braft::SegmentLogStorage* storage = new braft::SegmentLogStorage("./data");
    braft::ConfigurationManager* configuration_manager = new braft::ConfigurationManager;
    ASSERT_EQ(0, storage->init(configuration_manager));
    braft::LogEntry* entry = new braft::LogEntry;
    entry->type = braft::ENTRY_TYPE_DATA;
    entry->id.index = 1;
    entry->id.term = 1;
    std::string data;
    data.resize(512 * 1024 * 1024, 'a');
    entry->data.append(data);
    ASSERT_EQ(0, storage->append_entry(entry));
    entry->Release();
    entry = storage->get_entry(1);
    ASSERT_EQ(data, entry->data.to_string());
    entry->Release();

    ASSERT_EQ(1, storage->_first_log_index); 
    ASSERT_EQ(1, storage->_last_log_index);
    ASSERT_EQ(0, storage->_segments.size());
    scoped_refptr<braft::Segment> segment = storage->open_segment(); 
    ASSERT_EQ(1, storage->_segments.size());

    braft::SegmentLogStorage* storage2 = new braft::SegmentLogStorage("./data");
    braft::ConfigurationManager* configuration_manager2 = new braft::ConfigurationManager;
    ASSERT_EQ(0, storage2->init(configuration_manager2));
    ASSERT_EQ(1, storage2->_first_log_index); 
    ASSERT_EQ(1, storage2->_last_log_index);
    ASSERT_EQ(1, storage2->_segments.size());
}

TEST_F(LogStorageTest, reboot_with_checksum_type_changed) {
    system("rm -rf ./data");
    braft::SegmentLogStorage* storage = new braft::SegmentLogStorage("./data");
    braft::ConfigurationManager* configuration_manager = new braft::ConfigurationManager;
    ASSERT_EQ(0, storage->init(configuration_manager));
    storage->_checksum_type = 0;  // murmurhash
    for (int i = 0; i < 10; i++) {
        braft::LogEntry* entry = new braft::LogEntry();
        entry->type = braft::ENTRY_TYPE_DATA;
        entry->id.term = 1;
        entry->id.index = i + 1;

        char data_buf[128];
        snprintf(data_buf, sizeof(data_buf), "hello, world: %d", i + 1);
        entry->data.append(data_buf);

        ASSERT_EQ(0, storage->append_entry(entry));

        entry->Release();
    }
    delete storage;
    storage = new braft::SegmentLogStorage("./data");
    ASSERT_EQ(0, storage->init(configuration_manager));
    storage->_checksum_type = 1;  // crc32
    for (int i = 10; i < 20; i++) {
        braft::LogEntry* entry = new braft::LogEntry();
        entry->type = braft::ENTRY_TYPE_DATA;
        entry->id.term = 1;
        entry->id.index = i + 1;

        char data_buf[128];
        snprintf(data_buf, sizeof(data_buf), "hello, world: %d", i + 1);
        entry->data.append(data_buf);

        ASSERT_EQ(0, storage->append_entry(entry));

        entry->Release();
    }
    delete storage;
    storage = new braft::SegmentLogStorage("./data");
    ASSERT_EQ(0, storage->init(configuration_manager));
    for (int index = 1; index <= 20; ++index) {
        braft::LogEntry* entry = storage->get_entry(index);
        ASSERT_EQ(entry->id.term, 1);
        ASSERT_EQ(entry->type, braft::ENTRY_TYPE_DATA);
        ASSERT_EQ(entry->id.index, index);

        char data_buf[128];
        snprintf(data_buf, sizeof(data_buf), "hello, world: %d", index);
        ASSERT_EQ(data_buf, entry->data.to_string());
        entry->Release();
    }
    
    delete storage;
}

TEST_F(LogStorageTest, joint_configuration) {
    system("rm -rf ./data");
    braft::ConfigurationManager cm;
    std::unique_ptr<braft::SegmentLogStorage>
                log_storage(new braft::SegmentLogStorage("./data"));
    ASSERT_EQ(0, log_storage->init(&cm));
    for (int i = 1; i <= 20; ++i) {
        scoped_refptr<braft::LogEntry> entry = new braft::LogEntry;
        entry->id = braft::LogId(i, 1);
        entry->peers = new std::vector<braft::PeerId>;
        entry->type = braft::ENTRY_TYPE_CONFIGURATION;
        for (int j = 0; j < 3; ++j) {
            entry->peers->push_back("127.0.0.1:" + std::to_string(i + j));
        }
        entry->old_peers = new std::vector<braft::PeerId>;
        for (int j = 1; j <= 3; ++j) {
            entry->old_peers->push_back("127.0.0.1:" + std::to_string(i + j));
        }
        ASSERT_EQ(0, log_storage->append_entry(entry));
    }

    for (int i = 1; i <= 20; ++i) {
        braft::LogEntry* entry = log_storage->get_entry(i);
        ASSERT_TRUE(entry != NULL);
        ASSERT_EQ(entry->type, braft::ENTRY_TYPE_CONFIGURATION);
        ASSERT_TRUE(entry->peers != NULL);
        ASSERT_TRUE(entry->old_peers != NULL);
        braft::Configuration conf;
        for (int j = 0; j < 3; ++j) {
            conf.add_peer("127.0.0.1:" + std::to_string(i + j));
        }
        braft::Configuration old_conf;
        for (int j = 1; j <= 3; ++j) {
            old_conf.add_peer("127.0.0.1:" + std::to_string(i + j));
        }
        ASSERT_TRUE(conf.equals(*entry->peers))
            << conf << " xxxx " << braft::Configuration(*entry->peers);
                    
        ASSERT_TRUE(old_conf.equals(*entry->old_peers));
        entry->Release();
    }

    // Restart
    log_storage.reset(new braft::SegmentLogStorage("./data"));
    ASSERT_EQ(0, log_storage->init(&cm));
    for (int i = 1; i <= 20; ++i) {
        braft::LogEntry* entry = log_storage->get_entry(i);
        ASSERT_TRUE(entry != NULL);
        ASSERT_EQ(entry->type, braft::ENTRY_TYPE_CONFIGURATION);
        ASSERT_TRUE(entry->peers != NULL);
        ASSERT_TRUE(entry->old_peers != NULL);
        braft::Configuration conf;
        for (int j = 0; j < 3; ++j) {
            conf.add_peer("127.0.0.1:" + std::to_string(i + j));
        }
        braft::Configuration old_conf;
        for (int j = 1; j <= 3; ++j) {
            old_conf.add_peer("127.0.0.1:" + std::to_string(i + j));
        }
        ASSERT_TRUE(conf.equals(*entry->peers))
            << conf << " xxxx " << braft::Configuration(*entry->peers);
                    
        ASSERT_TRUE(old_conf.equals(*entry->old_peers));
        entry->Release();
    }

    for (int i = 1; i <= 20; ++i) {
        braft::LogEntry* entry = log_storage->get_entry(i);
        ASSERT_TRUE(entry != NULL);
        ASSERT_EQ(entry->type, braft::ENTRY_TYPE_CONFIGURATION);
        ASSERT_TRUE(entry->peers != NULL);
        ASSERT_TRUE(entry->old_peers != NULL);
        ASSERT_EQ(1, entry->id.term);
        braft::Configuration conf;
        for (int j = 0; j < 3; ++j) {
            conf.add_peer("127.0.0.1:" + std::to_string(i + j));
        }
        braft::Configuration old_conf;
        for (int j = 1; j <= 3; ++j) {
            old_conf.add_peer("127.0.0.1:" + std::to_string(i + j));
        }
        ASSERT_TRUE(conf.equals(*entry->peers));
        ASSERT_TRUE(old_conf.equals(*entry->old_peers));
        entry->Release();
    }

    for (int i = 1; i <= 20; ++i) {
        braft::ConfigurationEntry entry;
        cm.get(i, &entry);
        ASSERT_EQ(braft::LogId(i, 1), entry.id);
        braft::Configuration conf;
        for (int j = 0; j < 3; ++j) {
            conf.add_peer("127.0.0.1:" + std::to_string(i + j));
        }
        braft::Configuration old_conf;
        for (int j = 1; j <= 3; ++j) {
            old_conf.add_peer("127.0.0.1:" + std::to_string(i + j));
        }
        ASSERT_TRUE(conf.equals(entry.conf));
        ASSERT_TRUE(old_conf.equals(entry.old_conf));
    }
}

TEST_F(LogStorageTest, append_close_load_append_with_io_metric) {
    ::system("rm -rf data");
    braft::IOMetric metric;
    braft::FLAGS_raft_trace_append_entry_latency = true;
    braft::LogStorage* storage = new braft::SegmentLogStorage("./data");
    braft::ConfigurationManager* configuration_manager = new braft::ConfigurationManager;
    ASSERT_EQ(0, storage->init(configuration_manager));

    // append entry
    for (int i = 0; i < 100000; i++) {
        std::vector<braft::LogEntry*> entries;
        for (int j = 0; j < 5; j++) {
            int64_t index = 5*i + j + 1;
            braft::LogEntry* entry = new braft::LogEntry();
            entry->type = braft::ENTRY_TYPE_DATA;
            entry->id.term = 1;
            entry->id.index = index;

            char data_buf[128];
            snprintf(data_buf, sizeof(data_buf), "hello, world: %ld", index);
            entry->data.append(data_buf);
            entries.push_back(entry);
        }

        ASSERT_EQ(5, storage->append_entries(entries, &metric));

        for (size_t j = 0; j < entries.size(); j++) {
            delete entries[j];
        }
    }

    ASSERT_NE(0, metric.open_segment_time_us);
    ASSERT_NE(0, metric.append_entry_time_us);
    ASSERT_NE(0, metric.sync_segment_time_us);

    LOG(INFO) << metric;

    delete storage;
    delete configuration_manager;

    // reinit 
    storage = new braft::SegmentLogStorage("./data");
    configuration_manager = new braft::ConfigurationManager;
    ASSERT_EQ(0, storage->init(configuration_manager));

    // append entry
    for (int i = 100000; i < 200000; i++) {
        std::vector<braft::LogEntry*> entries;
        for (int j = 0; j < 5; j++) {
            int64_t index = 5*i + j + 1;
            braft::LogEntry* entry = new braft::LogEntry();
            entry->type = braft::ENTRY_TYPE_DATA;
            entry->id.term = 2;
            entry->id.index = index;

            char data_buf[128];
            snprintf(data_buf, sizeof(data_buf), "hello, world: %ld", index);
            entry->data.append(data_buf);
            entries.push_back(entry);
        }

        ASSERT_EQ(5, storage->append_entries(entries, &metric));

        for (size_t j = 0; j < entries.size(); j++) {
            delete entries[j];
        }
    }

    // check and read
    ASSERT_EQ(storage->first_log_index(), 1);
    ASSERT_EQ(storage->last_log_index(), 200000*5);

    for (int i = 0; i < 200000*5; i++) {
        int64_t index = i + 1;
        braft::LogEntry* entry = storage->get_entry(index);
        if (i < 100000*5) {
            ASSERT_EQ(entry->id.term, 1);
        } else {
            ASSERT_EQ(entry->id.term, 2);
        }
        ASSERT_EQ(entry->type, braft::ENTRY_TYPE_DATA);
        ASSERT_EQ(entry->id.index, index);

        char data_buf[128];
        snprintf(data_buf, sizeof(data_buf), "hello, world: %ld", index);
        ASSERT_EQ(data_buf, entry->data.to_string());
        entry->Release();
    }

    delete storage;
    delete configuration_manager;
}

/** Guards g_size_at_fsync. */
static std::mutex g_fsync_mutex;
/** The size each file had when it was last fsynced, by inode. */
static std::map<ino_t, off_t> g_size_at_fsync;

/**
 * @brief Replaces libc's fsync in this binary, to record what is synced.
 * @param fd The file.
 * @return What the system call returns.
 */
extern "C" int fsync(int fd) {
    struct stat st;
    if (fstat(fd, &st) == 0) {
        std::lock_guard<std::mutex> lk(g_fsync_mutex);
        g_size_at_fsync.insert_or_assign(st.st_ino, st.st_size);
    }
    return syscall(SYS_fsync, fd);
}

/**
 * @brief Tests of --raft_preallocate_segments: what a crash can leave in a
 * preallocated segment, and what loading it makes of that.
 *
 * A crash is simulated by deleting the storage, which closes no segment, and
 * zeroing the part of the open segment that had not reached the disk.
 */
class PreallocatedLogTest : public testing::Test {
protected:
    /** Size of the segments in these tests, in bytes. */
    static constexpr int kSegmentBytes = 256 * 1024;

    void SetUp() {
        GFLAGS_NS::SetCommandLineOption("minloglevel", "3");
        braft::FLAGS_raft_sync = true;
        braft::FLAGS_raft_preallocate_segments = true;
        braft::FLAGS_raft_max_segment_size = kSegmentBytes;
        ::system("rm -rf data");
        ASSERT_EQ(0, open());
    }

    void TearDown() {
        crash();
        ::system("rm -rf data");
    }

    /**
     * @brief Loads the log directory.
     * @return SegmentLogStorage::init()'s result.
     */
    int open() {
        _configuration_manager.reset(new braft::ConfigurationManager);
        _storage.reset(new braft::SegmentLogStorage("./data"));
        return _storage->init(_configuration_manager.get());
    }

    /** @brief Drops the storage without closing its open segment. */
    void crash() {
        _storage.reset();
        _configuration_manager.reset();
    }

    /** @brief Waits until the background thread has a spare segment ready. */
    void wait_for_spare() {
        for (int i = 0; i < 1000; ++i) {
            if (::access("./data/prealloc_segment.ready.tmp", F_OK) == 0) {
                return;
            }
            usleep(10000);
        }
        FAIL() << "no spare segment after 10 s";
    }

    /**
     * @brief Appends one batch of entries of term 1.
     * @param count The number of entries.
     * @param body_bytes The size of each body, filled with non-zero bytes.
     */
    void append(int count, size_t body_bytes) {
        std::vector<braft::LogEntry*> entries;
        const int64_t first = _storage->last_log_index() + 1;
        for (int i = 0; i < count; ++i) {
            braft::LogEntry* entry = new braft::LogEntry();
            entry->type = braft::ENTRY_TYPE_DATA;
            entry->id = braft::LogId(first + i, 1);
            entry->data.append(std::string(body_bytes, 'a' + (first + i) % 26));
            entries.push_back(entry);
        }
        ASSERT_EQ(count, _storage->append_entries(entries, NULL));
        for (size_t i = 0; i < entries.size(); ++i) {
            entries[i]->Release();
        }
    }

    /**
     * @brief Appends one entry.
     * @param body Its body.
     * @param term Its term.
     */
    void append_body(const std::string& body, int64_t term = 1) {
        braft::LogEntry* entry = new braft::LogEntry();
        entry->type = braft::ENTRY_TYPE_DATA;
        entry->id = braft::LogId(_storage->last_log_index() + 1, term);
        entry->data.append(body);
        ASSERT_EQ(1, _storage->append_entries({entry}, NULL));
        entry->Release();
    }

    /**
     * @brief Checks that the log ends at an entry, and reads every entry.
     * @param last_index The last entry's index.
     * @param body_bytes The size of each body.
     */
    void check_entries(int64_t last_index, size_t body_bytes) {
        ASSERT_EQ(last_index, _storage->last_log_index());
        for (int64_t i = 1; i <= last_index; ++i) {
            braft::LogEntry* entry = _storage->get_entry(i);
            ASSERT_TRUE(entry != NULL) << "index " << i;
            ASSERT_EQ(std::string(body_bytes, 'a' + i % 26),
                      entry->data.to_string());
            entry->Release();
        }
    }

    /**
     * @brief Overwrites a part of the first open segment's file.
     * @param offset Where to start.
     * @param bytes The new bytes.
     */
    void overwrite(off_t offset, const std::string& bytes) {
        const int fd = ::open("./data/log_inprogress_00000000000000000001",
                              O_WRONLY);
        ASSERT_GE(fd, 0);
        ASSERT_EQ((ssize_t)bytes.size(),
                  ::pwrite(fd, bytes.data(), bytes.size(), offset));
        ::close(fd);
    }

    /** @brief Forgets the fsyncs so far. */
    void forget_fsyncs() {
        std::lock_guard<std::mutex> lk(g_fsync_mutex);
        g_size_at_fsync.clear();
    }

    /**
     * @brief Looks up the last fsync of the first open segment.
     * @return The file's size then, or -1 if it was not fsynced.
     */
    off_t size_at_fsync() {
        struct stat st;
        if (::stat("./data/log_inprogress_00000000000000000001", &st) != 0) {
            return -1;
        }
        std::lock_guard<std::mutex> lk(g_fsync_mutex);
        const auto it = g_size_at_fsync.find(st.st_ino);
        return it == g_size_at_fsync.end() ? -1 : it->second;
    }

    /** Restores the flags the tests set. */
    GFLAGS_NS::FlagSaver _flag_saver;
    std::unique_ptr<braft::ConfigurationManager> _configuration_manager;
    std::unique_ptr<braft::SegmentLogStorage> _storage;
};

TEST_F(PreallocatedLogTest, load_ends_at_the_zero_tail) {
    wait_for_spare();
    append(10, 100);
    const char* path = "./data/log_inprogress_00000000000000000001";
    ASSERT_EQ(kSegmentBytes, file_size(path));

    crash();
    ASSERT_EQ(0, open());
    check_entries(10, 100);
    ASSERT_EQ(10 * (24 + 100), file_size(path));

    append(10, 100);
    crash();
    ASSERT_EQ(0, open());
    check_entries(20, 100);
}

TEST_F(PreallocatedLogTest, segments_are_trimmed_when_closed) {
    // Several segments, some from a spare and some not.
    for (int i = 0; i < 40; ++i) {
        append(50, 1000);
    }
    wait_for_spare();
    append(300, 1000);
    ASSERT_GT(_storage->_segments.size(), 5u);
    for (auto& index_and_segment : _storage->_segments) {
        const braft::Segment& segment = *index_and_segment.second;
        char path[128];
        snprintf(path, sizeof(path), "./data/log_%020" PRId64 "_%020" PRId64,
                 segment._first_index, segment._last_index.load());
        ASSERT_EQ(segment._bytes, file_size(path));
    }
    crash();
    ASSERT_EQ(0, open());
    check_entries(2300, 1000);
}

TEST_F(PreallocatedLogTest, a_closed_segment_is_synced) {
    // One batch that fills several segments: the sync at its end covers the
    // last one only.
    for (const bool preallocate : {true, false}) {
        crash();
        ::system("rm -rf data");
        braft::FLAGS_raft_preallocate_segments = preallocate;
        ASSERT_EQ(0, open());
        append(2000, 1000);
        ASSERT_GT(_storage->_segments.size(), 5u);
        for (auto& index_and_segment : _storage->_segments) {
            ASSERT_EQ(0, index_and_segment.second->_unsynced_bytes)
                << "segment from " << index_and_segment.first
                << " preallocate " << preallocate;
        }
    }
}

TEST_F(PreallocatedLogTest, a_torn_body_ends_the_log) {
    wait_for_spare();
    append(10, 1000);
    crash();
    // Entry 6's body reached the disk only up to a sector boundary.
    const off_t entry = 5 * (24 + 1000);
    const off_t sector = (entry + 24 + 511) / 512 * 512;
    overwrite(sector, std::string(kSegmentBytes - sector, 0));
    ASSERT_EQ(0, open());
    check_entries(5, 1000);
}

TEST_F(PreallocatedLogTest, a_cut_is_synced_before_the_next_append) {
    // Otherwise a crash during the sync of that append can bring the old bytes
    // back behind it.
    for (const bool preallocate : {true, false}) {
        crash();
        ::system("rm -rf data");
        braft::FLAGS_raft_preallocate_segments = preallocate;
        ASSERT_EQ(0, open());
        if (preallocate) {
            wait_for_spare();
        }
        append(10, 1000);
        crash();
        // Entry 9 is torn: in a preallocated file its body lost a sector, a
        // file that grows just ends inside it.
        const off_t entry = 8 * (24 + 1000);
        if (preallocate) {
            overwrite((entry + 24 + 511) / 512 * 512, std::string(512, 0));
        } else {
            ASSERT_EQ(0, ::truncate(
                "./data/log_inprogress_00000000000000000001", entry + 500));
        }
        forget_fsyncs();
        ASSERT_EQ(0, open());
        check_entries(8, 1000);
        ASSERT_EQ(entry, size_at_fsync()) << "preallocate " << preallocate;

        forget_fsyncs();
        ASSERT_EQ(0, _storage->truncate_suffix(5));
        check_entries(5, 1000);
        ASSERT_EQ(5 * (24 + 1000), size_at_fsync())
            << "preallocate " << preallocate;
    }
}

TEST_F(PreallocatedLogTest, a_torn_header_ends_the_log) {
    // Every way a header can cross a sector boundary.
    for (int cut = 1; cut < 24; ++cut) {
        crash();
        ::system("rm -rf data");
        ASSERT_EQ(0, open());
        wait_for_spare();
        // Entry 2's header starts `cut' bytes before a boundary.
        const size_t body_bytes = 1024 - cut - 24;
        append(3, body_bytes);
        crash();
        overwrite(1024, std::string(kSegmentBytes - 1024, 0));
        ASSERT_EQ(0, open()) << "cut " << cut;
        check_entries(1, body_bytes);
        append(3, body_bytes);
        check_entries(4, body_bytes);
    }
}

TEST_F(PreallocatedLogTest, a_header_torn_at_its_start_ends_the_log) {
    // The term's first byte is not zero, so losing it damages the header.
    const int64_t term = (1LL << 56) + 1;
    for (int cut = 1; cut < 24; ++cut) {
        crash();
        ::system("rm -rf data");
        ASSERT_EQ(0, open());
        wait_for_spare();
        // Entry 1's body is all zeros, as if never written, so only entry 2's
        // header, which starts `cut' bytes before a boundary, shows that the
        // sector did not reach the disk.
        append_body(std::string(1024 - cut - 24, 0), term);
        append_body(std::string(1000, 'x'), term);
        append_body(std::string(1000, 'y'), term);
        crash();
        overwrite(512, std::string(512, 0));
        ASSERT_EQ(0, open()) << "cut " << cut;
        ASSERT_EQ(1, _storage->last_log_index()) << "cut " << cut;
    }
}

TEST_F(PreallocatedLogTest, a_corrupted_header_across_sectors_fails_the_load) {
    // The part of the header before the boundary can be zeros without any
    // damage: a small term starts with up to seven of them.
    for (int cut = 1; cut < 24; ++cut) {
        crash();
        ::system("rm -rf data");
        ASSERT_EQ(0, open());
        wait_for_spare();
        append_body(std::string(1024 - cut - 24, 'x'));
        append(3, 1000);
        crash();
        overwrite(1024 - cut + 9, "\x7f");
        ASSERT_NE(0, open()) << "cut " << cut;
    }
}

TEST_F(PreallocatedLogTest, zeros_at_the_ends_of_a_corrupted_entry_do_not_end_the_log) {
    for (int edge = 1; edge < 24; ++edge) {
        crash();
        ::system("rm -rf data");
        ASSERT_EQ(0, open());
        wait_for_spare();
        // Entry 2 starts `edge' bytes before a boundary and its body ends with
        // `edge' zeros after another one.
        append_body(std::string(1024 - edge - 24, 'x'));
        append_body(std::string(1000 + edge, 'y') + std::string(edge, 0));
        append(3, 1000);
        crash();
        overwrite(1024 - edge + 24 + 9, "\x7f");
        ASSERT_EQ(0, open()) << "edge " << edge;
        ASSERT_EQ(5, _storage->last_log_index()) << "edge " << edge;
        ASSERT_TRUE(_storage->get_entry(2) == NULL) << "edge " << edge;
    }
}

TEST_F(PreallocatedLogTest, a_corrupted_header_fails_the_load) {
    wait_for_spare();
    append(10, 1000);
    crash();
    // Not something a crash leaves: part of a sector has other bytes.
    overwrite(5 * (24 + 1000) + 9, "\x7f");
    ASSERT_NE(0, open());
}

TEST_F(PreallocatedLogTest, a_corrupted_body_does_not_end_the_log) {
    wait_for_spare();
    append(10, 1000);
    crash();
    // The entries after the corrupted one may have been acknowledged.
    overwrite(5 * (24 + 1000) + 24 + 9, "\x7f");
    ASSERT_EQ(0, open());
    ASSERT_EQ(10, _storage->last_log_index());
    ASSERT_TRUE(_storage->get_entry(6) == NULL);
}

TEST_F(PreallocatedLogTest, any_sectors_lost_from_the_last_batch) {
    // The test decides which sectors reach the disk, so no sync is needed.
    braft::FLAGS_raft_sync = false;
    const char* path = "./data/log_inprogress_00000000000000000001";
    for (int round = 0; round < 200; ++round) {
        crash();
        ::system("rm -rf data");
        ASSERT_EQ(0, open());
        wait_for_spare();
        std::mt19937 rng(round);
        // Small terms start with zero bytes, large ones do not.
        const int64_t term = 1LL << (rng() % 63);
        // Bodies of any size; about half of them are all zeros.
        std::vector<std::string> bodies(1 + rng() % 40);
        for (std::string& body : bodies) {
            body.resize(rng() % 1500);
            const bool zeros = rng() % 2;
            for (char& c : body) {
                c = zeros ? 0 : rng() % 256;
            }
        }
        // The first batch is on the disk completely.
        const size_t synced = rng() % bodies.size();
        std::string before(kSegmentBytes, 0);
        for (size_t i = 0; i < bodies.size(); ++i) {
            if (i > 0 && i == synced) {
                ASSERT_TRUE(butil::ReadFileToString(butil::FilePath(path), &before));
            }
            append_body(bodies[i], term);
        }
        crash();
        // Of the rest, any subset of the sectors.
        for (size_t sector = 0; sector < before.size(); sector += 512) {
            if (rng() % 8 == 0) {
                overwrite(sector, before.substr(sector, 512));
            }
        }
        ASSERT_EQ(0, open()) << "round " << round;
        ASSERT_GE(_storage->last_log_index(), (int64_t)synced) << "round " << round;
        for (int64_t i = 1; i <= _storage->last_log_index(); ++i) {
            braft::LogEntry* entry = _storage->get_entry(i);
            ASSERT_TRUE(entry != NULL) << "round " << round << " index " << i;
            ASSERT_EQ(bodies[i - 1], entry->data.to_string());
            entry->Release();
        }
    }
}

TEST_F(PreallocatedLogTest, a_preallocated_segment_loads_with_the_flag_off) {
    // As in a rollback after a normal stop: only the zero tail is cut.
    wait_for_spare();
    append(10, 1000);
    crash();
    braft::FLAGS_raft_preallocate_segments = false;
    ASSERT_EQ(0, open());
    check_entries(10, 1000);
    ASSERT_EQ(10 * (24 + 1000),
              file_size("./data/log_inprogress_00000000000000000001"));
}

TEST_F(PreallocatedLogTest, with_the_flag_off_a_zeroed_sector_is_corruption) {
    // Entry 6 starts at a sector boundary.
    const off_t entry = 5 * (24 + 1000);
    for (const bool preallocate : {true, false}) {
        for (const off_t sector : {entry, entry + 512}) {
            crash();
            ::system("rm -rf data");
            braft::FLAGS_raft_preallocate_segments = preallocate;
            ASSERT_EQ(0, open());
            if (preallocate) {
                wait_for_spare();
            }
            append(10, 1000);
            crash();
            overwrite(sector, std::string(512, 0));
            braft::FLAGS_raft_preallocate_segments = false;
            if (sector == entry) {
                // The header is lost.
                ASSERT_NE(0, open()) << "preallocate " << preallocate;
            } else {
                ASSERT_EQ(0, open()) << "preallocate " << preallocate;
                ASSERT_EQ(10, _storage->last_log_index());
                ASSERT_TRUE(_storage->get_entry(6) == NULL);
            }
            // With the flag on, the log ends at the entry.
            crash();
            braft::FLAGS_raft_preallocate_segments = true;
            ASSERT_EQ(0, open());
            check_entries(5, 1000);
        }
    }
}

TEST_F(PreallocatedLogTest, a_spare_left_by_a_crash_is_removed) {
    wait_for_spare();
    crash();
    braft::FLAGS_raft_preallocate_segments = false;
    ASSERT_EQ(0, open());
    ASSERT_NE(0, ::access("./data/prealloc_segment.ready.tmp", F_OK));
    append(10, 100);
    check_entries(10, 100);
}
