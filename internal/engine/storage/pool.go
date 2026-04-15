// pool.go 实现了缓冲区池，用于减少高并发 IO 过程中的内存分配。

package storage

import (
	"sync"
)

var (
	// BufferPool32K 用于基础分片读写 (32KB)
	BufferPool32K = sync.Pool{
		New: func() interface{} {
			return make([]byte, 32*1024)
		},
	}

	// BufferPool64K 用于流式输出 (64KB)
	BufferPool64K = sync.Pool{
		New: func() interface{} {
			return make([]byte, 64*1024)
		},
	}
)
