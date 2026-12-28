package storage

import (
	"sync"

	"github.com/ssg2526/shunyaDB/config"
)

type WriteCooridinator struct {
	mu            sync.Mutex
	storage       *Storage
	reqQ          chan *writeReq
	maxBatchCount int
	maxBatchBytes int
}

func InitCoordinator(storage *Storage) *WriteCooridinator {
	wc := &WriteCooridinator{
		reqQ:          make(chan *writeReq, 1024),
		storage:       storage,
		maxBatchCount: config.ShunyaConfigs.MaxWriteBatchProcessingCount,
		maxBatchBytes: config.ShunyaConfigs.MaxWriteBatchProcessingBytes,
	}

	wc.storage.bg.Go(wc.run)

	return wc

}

func (wc *WriteCooridinator) run() {
	batch := make([]*writeReq, 0, wc.maxBatchCount)
	for {
		var firstReq *writeReq
		select {
		case firstReq = <-wc.reqQ:
		case <-wc.storage.ctx.Done():
			return
		}

		batch = append(batch[:0], firstReq)
		bytes := len(firstReq.key) + len(firstReq.value)

	drain:
		for len(batch) < wc.maxBatchCount && bytes < wc.maxBatchBytes {
			select {
			case req := <-wc.reqQ:
				batch = append(batch, req)
				bytes += len(req.key) + len(req.value)
			default:
				break drain
			}
		}

		wc.commitBatch(batch)
	}
}

func (wc *WriteCooridinator) commitBatch(batch []*writeReq) {
	encodedWalCommandBatch := EncodeWalCommandBatch(batch)
	lsnBatch, err := wc.storage.appendToWal(encodedWalCommandBatch)
	if err != nil {
		for _, req := range batch {
			req.done <- err
		}
		return
	}
	for i, lsn := range lsnBatch {
		// Using wal references of the command for memtable hence zero copy after wall allocation.
		// memtable refer to the same objects. can further be reduced to just 1 allocation (marshal can avoid copying again)
		op, key, value := DecodeWalCommand(encodedWalCommandBatch[i])
		wc.storage.applyToMemtable(op, key, value, lsn)
		wc.storage.visibleLsn.Store(uint64(lsn))
		batch[i].done <- nil
	}
}
