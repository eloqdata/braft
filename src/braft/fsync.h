// Copyright (c) 2016 Baidu.com, Inc. All Rights Reserved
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

// Authors: Zhangyi Chen(chenzhangyi01@baidu.com)
//          Xiong,Kai(xiongkai@baidu.com)

#ifndef  BRAFT_FSYNC_H
#define  BRAFT_FSYNC_H

#include <errno.h>
#include <unistd.h>
#include <fcntl.h>
#include <gflags/gflags.h>
#include <bthread/bthread.h>
#include "braft/storage.h"

namespace braft {

DECLARE_bool(raft_use_fsync_rather_than_fdatasync);
DECLARE_bool(raft_use_bthread_fsync);

/**
 * @brief fsync or fdatasync. With --raft_use_bthread_fsync, a call on a brpc
 * worker with an io_uring blocks only the calling bthread.
 * @param fd The file or directory.
 * @param datasync true for fdatasync.
 * @return 0 on success, -1 on failure with errno set.
 */
inline int bthread_or_blocking_sync(int fd, bool datasync) {
    if (FLAGS_raft_use_bthread_fsync) {
        const int res = datasync ? bthread_fdatasync(fd) : bthread_fsync(fd);
        if (res == 0) {
            return 0;
        }
        if (res != -1) {
            // The ring reports the error as a negative errno.
            errno = -res;
            return -1;
        }
        // -1: nothing was submitted, usually because this thread has no
        // io_uring.
    }
#ifdef __APPLE__
    return datasync ? fcntl(fd, F_FULLFSYNC) : fsync(fd);
#else
    return datasync ? fdatasync(fd) : fsync(fd);
#endif
}

/**
 * @brief Syncs a file with fsync or fdatasync, as
 * --raft_use_fsync_rather_than_fdatasync says.
 * @param fd The file.
 * @return 0 on success, -1 on failure with errno set.
 */
inline int raft_fsync(int fd) {
    return bthread_or_blocking_sync(
        fd, !FLAGS_raft_use_fsync_rather_than_fdatasync);
}

inline bool raft_sync_meta() {
    return FLAGS_raft_sync || FLAGS_raft_sync_meta;
}

}  //  namespace braft

#endif  //BRAFT_FSYNC_H
