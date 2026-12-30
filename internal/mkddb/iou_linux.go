//go:build linux

package mkddb

import (
	"errors"
	"runtime"
	"sync/atomic"
	"syscall"
	"unsafe"
)

// Linux io_uring single-op fsync path (opt-in via DB.SetIOUring / --io-uring).
// Falls back to os.File.Sync whenever io_uring is unavailable or denied.

const (
	iouSysSetup = 425
	iouSysEnter = 426

	iouOffsetSQRing = 0
	iouOffsetCQRing = 0x8000000
	iouOffsetSQEs   = 0x10000000

	iouOpFsync    = 3
	iouEnterGetEv = 1
)

type iouRingOffsets struct {
	Head        uint32
	Tail        uint32
	RingMask    uint32
	RingEntries uint32
	Flags       uint32
	Dropped     uint32
	Array       uint32
	Resv1       uint32
	Resv2       uint64
}

type iouCQOffsets struct {
	Head        uint32
	Tail        uint32
	RingMask    uint32
	RingEntries uint32
	Overflow    uint32
	CQEs        uint32
	Flags       uint32
	Resv1       uint32
	Resv2       uint64
}

type iouParams struct {
	SqEntries    uint32
	CqEntries    uint32
	Flags        uint32
	SqThreadCPU  uint32
	SqThreadIdle uint32
	Features     uint32
	WqFd         uint32
	Resv         [3]uint32
	SqOff        iouRingOffsets
	CqOff        iouCQOffsets
}

func ioUringFsync(fd int) (bool, error) {
	var params iouParams
	r1, _, errno := syscall.Syscall(iouSysSetup, 2, uintptr(unsafe.Pointer(&params)), 0)
	if errno != 0 {
		return false, errno
	}
	ringFd := int(r1)
	defer syscall.Close(ringFd)
	if params.SqEntries == 0 || params.CqEntries == 0 {
		return false, errors.New("io_uring returned zero entries")
	}
	sqRingSize := int(params.SqOff.Array) + int(params.SqEntries)*4
	cqRingSize := int(params.CqOff.CQEs) + int(params.CqEntries)*16
	sqeSize := int(params.SqEntries) * 64
	sqRing, err := syscall.Mmap(ringFd, iouOffsetSQRing, sqRingSize, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		return false, err
	}
	defer syscall.Munmap(sqRing)
	cqRing, err := syscall.Mmap(ringFd, iouOffsetCQRing, cqRingSize, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		return false, err
	}
	defer syscall.Munmap(cqRing)
	sqes, err := syscall.Mmap(ringFd, iouOffsetSQEs, sqeSize, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		return false, err
	}
	defer syscall.Munmap(sqes)

	u32At := func(base []byte, off uint32) *uint32 {
		return (*uint32)(unsafe.Pointer(&base[off]))
	}
	tailPtr := u32At(sqRing, params.SqOff.Tail)
	maskPtr := u32At(sqRing, params.SqOff.RingMask)
	arrayPtr := u32At(sqRing, params.SqOff.Array)

	tail := atomic.LoadUint32(tailPtr)
	idx := tail & atomic.LoadUint32(maskPtr)
	atomic.StoreUint32(arrayPtr, idx)
	off := int(idx) * 64
	for i := 0; i < 64; i++ {
		sqes[off+i] = 0
	}
	sqes[off] = iouOpFsync
	*(*int32)(unsafe.Pointer(&sqes[off+4])) = int32(fd)
	*(*uint32)(unsafe.Pointer(&sqes[off+28])) = 1 // IORING_FSYNC_DATASYNC
	atomic.StoreUint32(tailPtr, tail+1)
	runtime.KeepAlive(sqes)

	_, _, errno = syscall.Syscall6(iouSysEnter, uintptr(ringFd), 1, 1, iouEnterGetEv, 0, 0)
	if errno != 0 {
		return true, errno
	}
	cqHeadPtr := u32At(cqRing, params.CqOff.Head)
	cqMaskPtr := u32At(cqRing, params.CqOff.RingMask)
	cqesOff := int(params.CqOff.CQEs)
	head := atomic.LoadUint32(cqHeadPtr)
	cqeIdx := head & atomic.LoadUint32(cqMaskPtr)
	cqeOff := cqesOff + int(cqeIdx)*16
	res := *(*int32)(unsafe.Pointer(&cqRing[cqeOff+8]))
	atomic.StoreUint32(cqHeadPtr, head+1)
	runtime.KeepAlive(cqRing)
	if res < 0 {
		return true, syscall.Errno(-res)
	}
	return true, nil
}
