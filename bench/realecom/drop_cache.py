#!/usr/bin/env python3
"""Evict page cache for a data directory's regular files (cold benchmark pass)."""
import os
import sys

def drop(path):
    if not path or not os.path.exists(path):
        return
    if os.path.isfile(path):
        files = [path]
    else:
        files = []
        for root, _, names in os.walk(path):
            for n in names:
                files.append(os.path.join(root, n))
    for f in files:
        try:
            fd = os.open(f, os.O_RDONLY)
            try:
                os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
            finally:
                os.close(fd)
        except OSError:
            pass

for p in sys.argv[1:]:
    drop(p)
