package storage

import (
	"context"
	"sync"

	"github.com/ssg2526/shunya/config"
)

type WriteCooridinator struct {
	mu            sync.Mutex
	storage       *Storage
	reqQ          chan *writeReq
	maxBatchCount int
	maxBatchBytes int
	ctx           context.Context
	cancel        context.CancelFunc
}

func InitCoordinator(storage *Storage) *WriteCooridinator {
	wc := &WriteCooridinator{
		reqQ:          make(chan *writeReq, 1024),
		storage:       storage,
		maxBatchCount: config.ShunyaConfigs.MaxWriteBatchProcessingCount,
		maxBatchBytes: config.ShunyaConfigs.MaxWriteBatchProcessingBytes,
		ctx:           storage.ctx,
		cancel:        storage.cancel,
	}

	go wc.run()

	return wc

}

func (wc *WriteCooridinator) run() {
	batch := make([]*writeReq, 0, wc.maxBatchCount)
	for {
		var firstReq *writeReq
		select {
		case firstReq = <-wc.reqQ:
		case <-wc.ctx.Done():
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
	// TODO: later you can try using the same buffer to pass on to avoid allocating memory for wal ops
	lsnBatch := wc.storage.appendToWal(EncodeWalCommandBatch(batch))
	for i, lsn := range lsnBatch {
		wc.storage.applyToMemtable(batch[i].op, batch[i].key, batch[i].value, lsn)
		wc.storage.visibleLsn.Store(uint64(lsn))
		batch[i].done <- nil
	}
}
