package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sakura5215/codeyard/internal/harness/session"
)

// 会话日志存在数据库里：任何连接到数据库的进程都能读到同一个会话，
// 接入层的多个副本和执行器的多台机器靠它读写同一份对话记录。
func TestSessionLogStoredInDatabase(t *testing.T) {
	ctx := context.Background()
	st := testStore(t)
	cleanTables(t, st)

	id := "01SESSIONLOG0000000000000"
	// 第一个进程（执行器）写了几条记录。
	first := st.Log(id)
	// 数据库里的时间精确到微秒。
	at := time.Now().Truncate(time.Microsecond)
	for _, e := range []session.Entry{
		{Seq: 1, At: at, Kind: session.KindStart, Payload: []byte(`{"instruction":"写文件","model":"m"}`)},
		{Seq: 2, At: at, Kind: session.KindUserMessage, Payload: []byte(`{"content":"写文件"}`)},
		{Seq: 3, At: at, Kind: session.KindToolResult, Payload: []byte(`{"call_id":"c1","name":"write_file","output":"已写入 😀"}`)},
	} {
		if err := first.Append(ctx, e); err != nil {
			t.Fatalf("写入第 %d 条: %v", e.Seq, err)
		}
	}

	// 第二个进程（接入层的另一个副本）读到的是同样的内容，内容和写入时逐字节相同。
	entries, err := st.Log(id).Entries(ctx)
	if err != nil || len(entries) != 3 {
		t.Fatalf("应读到 3 条记录: %v %+v", err, entries)
	}
	for i, e := range entries {
		if e.Seq != uint64(i+1) || string(e.Payload) != string([]session.Entry{
			{Payload: []byte(`{"instruction":"写文件","model":"m"}`)},
			{Payload: []byte(`{"content":"写文件"}`)},
			{Payload: []byte(`{"call_id":"c1","name":"write_file","output":"已写入 😀"}`)},
		}[i].Payload) {
			t.Errorf("第 %d 条记录的内容变了: %+v", i+1, e)
		}
	}
	if entries[2].Kind != session.KindToolResult || !entries[2].At.Equal(at) {
		t.Errorf("记录的种类和时间应原样保存: %+v", entries[2])
	}

	// 内容相同的重复写入按成功处理：上一次写入其实已经成功，只是回答没收到。
	if err := first.Append(ctx, entries[2]); err != nil {
		t.Fatalf("内容相同的重复写入应按成功处理: %v", err)
	}
	// 内容不同说明有别的执行器在写同一个会话，应被拒绝。
	err = first.Append(ctx, session.Entry{Seq: 3, At: at, Kind: session.KindUserMessage, Payload: []byte(`{"content":"别的执行器写的"}`)})
	if !errors.Is(err, ErrSessionLogTaken) {
		t.Errorf("序号被别的记录占用时应报错，实际: %v", err)
	}

	// 还没有记录的会话读到空列表。
	if entries, err := st.Log("01EMPTYSESSION00000000000").Entries(ctx); err != nil || len(entries) != 0 {
		t.Errorf("空的会话应读到空列表: %v %+v", err, entries)
	}
}

// 序号在数据库里是连续递增的：每次调用之后顺序读取，序号正好接着上一条。
func TestSessionLogSequenceContinues(t *testing.T) {
	ctx := context.Background()
	st := testStore(t)
	cleanTables(t, st)

	// 第一次运行写了三条之后进程退出。
	id := "01SESSIONSEQ0000000000000"
	for i := 1; i <= 3; i++ {
		if err := st.Log(id).Append(ctx, session.Entry{Seq: uint64(i), At: time.Now(), Kind: session.KindUserMessage, Payload: []byte(`{"content":"x"}`)}); err != nil {
			t.Fatal(err)
		}
	}
	// 之后同一个会话又接了新任务，序号从 4 开始。
	log, err := session.Open(ctx, st.Log(id))
	if err != nil {
		t.Fatal(err)
	}
	e, err := log.Append(ctx, session.KindUserMessage, session.UserMessagePayload{Content: "继续"})
	if err != nil || e.Seq != 4 {
		t.Fatalf("新任务的序号应接着往下排: %+v %v", e, err)
	}
	// 再打开一次（模拟又一个任务接续），能读到全部 4 条。
	again, err := session.Open(ctx, st.Log(id))
	if err != nil {
		t.Fatal(err)
	}
	if entries, _ := again.Entries(); len(entries) != 4 {
		t.Errorf("应读到 4 条记录: %d", len(entries))
	}
}
