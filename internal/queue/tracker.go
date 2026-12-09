package queue

// offsetTracker 记录一个分区里哪些消息已经读出来、哪些已经处理完，并算出可以安全提交的位点。
//
// 位点提交的是"下一条要读的位置"。只有从起点开始、连续读出来的消息都处理完了，这个位置才能往后移。
type offsetTracker struct {
	// next 是可以提交的位置：它之前的消息都已处理完。
	next int64
	// last 是已经读出来的最大位置，-1 表示还没读过。
	last int64
	// pending 是已经读出来、还没处理完的消息位置。
	pending map[int64]struct{}
}

func newOffsetTracker(next int64) *offsetTracker {
	return &offsetTracker{next: next, last: -1, pending: map[int64]struct{}{}}
}

// add 记下一条消息开始处理。
func (t *offsetTracker) add(offset int64) {
	if offset > t.last {
		t.last = offset
	}
	t.pending[offset] = struct{}{}
}

// complete 记下一条消息处理完，返回新的可提交位置。位置没有变化时 advanced 为 false。
func (t *offsetTracker) complete(offset int64) (next int64, advanced bool) {
	delete(t.pending, offset)
	before := t.next
	for t.next <= t.last {
		// 下一个位置还没处理完（或者还没读出来），停在这里。
		if _, waiting := t.pending[t.next]; waiting {
			break
		}
		t.next++
	}
	return t.next, t.next != before
}

// inflight 返回还没处理完的消息数。
func (t *offsetTracker) inflight() int { return len(t.pending) }
