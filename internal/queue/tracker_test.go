package queue

import "testing"

func TestOffsetTrackerAdvancesOnlyContiguously(t *testing.T) {
	// 从位置 5 开始读。
	tr := newOffsetTracker(5)
	for _, off := range []int64{5, 6, 7} {
		tr.add(off)
	}
	if tr.inflight() != 3 {
		t.Fatalf("应有 3 条在处理，实际 %d", tr.inflight())
	}
	// 第 7 条先做完：第 5、6 条还没做完，位点不能动。
	if next, advanced := tr.complete(7); advanced || next != 5 {
		t.Fatalf("前面的消息没完成时位点不应前进: next=%d advanced=%v", next, advanced)
	}
	// 第 5 条做完：推进到第 6 条。
	if next, advanced := tr.complete(5); !advanced || next != 6 {
		t.Fatalf("应推进到 6: next=%d advanced=%v", next, advanced)
	}
	// 第 6 条做完：第 7 条已经完成，一次越过两条，推进到 8。
	if next, advanced := tr.complete(6); !advanced || next != 8 {
		t.Fatalf("应越过已经完成的第 7 条推进到 8: next=%d advanced=%v", next, advanced)
	}
	// 同一条消息重复报告完成时位点不变。
	if next, advanced := tr.complete(6); advanced || next != 8 {
		t.Fatalf("重复完成不应改变位点: next=%d advanced=%v", next, advanced)
	}
	// 空闲时读到第 8 条、做完，正常推进。
	tr.add(8)
	if next, _ := tr.complete(8); next != 9 {
		t.Fatalf("应推进到 9: %d", next)
	}
}

func TestOffsetTrackerManyInFlight(t *testing.T) {
	// 50 条同时在处理，按倒序完成：前 49 次都不推进，最后一次一次推进到底。
	tr := newOffsetTracker(0)
	for i := int64(0); i < 50; i++ {
		tr.add(i)
	}
	for i := int64(49); i > 0; i-- {
		if _, advanced := tr.complete(i); advanced {
			t.Fatalf("第 %d 条完成时不应推进", i)
		}
	}
	if next, advanced := tr.complete(0); !advanced || next != 50 {
		t.Fatalf("最后应推进到 50: next=%d advanced=%v", next, advanced)
	}
	if tr.inflight() != 0 {
		t.Errorf("全部完成后不应还有未完成的: %d", tr.inflight())
	}
}
