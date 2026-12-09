package store

import (
	"math/big"
	"testing"
	"time"
)

func TestSplitStatements(t *testing.T) {
	raw := "-- 注释\nCREATE TABLE a (\n  id INT\n);\n\n-- 另一条注释\nALTER TABLE a ADD x INT;\nSELECT 1"
	got := splitStatements(raw)
	if len(got) != 3 {
		t.Fatalf("应拆成 3 条语句，实际 %d: %q", len(got), got)
	}
	if got[0] != "CREATE TABLE a (\n  id INT\n);" {
		t.Errorf("第一条语句不对: %q", got[0])
	}
	if got[2] != "SELECT 1" {
		t.Errorf("没有分号结尾的最后一条语句也要保留: %q", got[2])
	}
}

func TestNewIDAtMatchesULIDEncoding(t *testing.T) {
	t.Cleanup(func() { resetIDState() })
	resetIDState()
	// 用大整数独立算一遍 ULID 的编码（时间戳后面依次接上 10 个随机字节，再按 32 进制写 26 位），
	// 和实现的逐位取法对照。
	ms := int64(1765171198765)
	var entropy [10]byte
	for i := range entropy {
		entropy[i] = byte(0x11 * (i + 1))
	}
	var want big.Int
	want.SetInt64(ms)
	for _, b := range entropy {
		want.Lsh(&want, 8)
		want.Or(&want, new(big.Int).SetInt64(int64(b)))
	}
	base := big.NewInt(32)
	var expect [26]byte
	for i := 25; i >= 0; i-- {
		var rem big.Int
		want.QuoRem(&want, base, &rem)
		expect[i] = alphabet[rem.Int64()]
	}
	got := NewIDAt(ms, entropy)
	if got != string(expect[:]) {
		t.Fatalf("编码与 ULID 不一致:\n得到 %s\n期望 %s", got, string(expect[:]))
	}
	// 时间戳为 1 毫秒、随机数为零：只有时间部分的最后一个字符是 1。
	resetIDState()
	if got := NewIDAt(1, [10]byte{}); got != "00000000010000000000000000" {
		t.Errorf("最小取值编码不对: %s", got)
	}
	resetIDState()
	var full [10]byte
	for i := range full {
		full[i] = 0xff
	}
	if NewIDAt(1<<48-1, full) != "7ZZZZZZZZZZZZZZZZZZZZZZZZZ" {
		t.Errorf("最大值编码不对: %s", NewIDAt(1<<48-1, full))
	}
}

func TestNewIDAtIsMonotonic(t *testing.T) {
	t.Cleanup(func() { resetIDState() })
	resetIDState()
	base := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC).UnixMilli()
	var prev string
	for i := 0; i < 1000; i++ {
		var entropy [10]byte
		entropy[9] = byte(i)
		id := NewIDAt(base+int64(i/2), entropy) // 同一毫秒内生成两次
		if prev != "" && id <= prev {
			t.Fatalf("标识没有严格递增: %s 之后生成了 %s", prev, id)
		}
		prev = id
	}
	// 时钟回拨时仍然递增，不会生成重复的标识。
	if back := NewIDAt(base-1000, [10]byte{}); back <= prev {
		t.Errorf("时钟回拨后生成的标识应该继续递增: %s 之后生成了 %s", prev, back)
	}
	if len(prev) != 26 || !IsValid(prev) {
		t.Errorf("标识格式不对: %s", prev)
	}
}

func TestNewIDIsUniqueAndOrdered(t *testing.T) {
	seen := map[ID]bool{}
	var prev ID
	for i := 0; i < 500; i++ {
		id, err := NewID()
		if err != nil {
			t.Fatal(err)
		}
		if seen[id] {
			t.Fatalf("生成了重复的标识: %s", id)
		}
		seen[id] = true
		if prev != "" && id <= prev {
			t.Fatalf("标识没有严格递增: %s 之后生成了 %s", prev, id)
		}
		prev = id
	}
}

func resetIDState() {
	idMu.Lock()
	lastMS, lastRand = 0, [10]byte{}
	idMu.Unlock()
}

func TestPriceCost(t *testing.T) {
	p := Price{PromptPerMillion: 2000, CachedPerMillion: 200, CompletionPerMillion: 8000}
	// 100 万未命中缓存的输入、100 万命中缓存的输入、100 万输出。
	u := Usage{PromptTokens: 1_500_000, CachedTokens: 500_000, CompletionTokens: 1_000_000}
	// 未命中 100 万：2000；命中 50 万：100；输出 100 万：8000。
	if got := p.Cost(u); got != 10100 {
		t.Errorf("Cost = %d，期望 10100", got)
	}
	// 缓存数比输入数还大时按输入数算：结果与缓存数等于输入数时相同，不会出现负数。
	if a, b := p.Cost(Usage{PromptTokens: 10, CachedTokens: 50}), p.Cost(Usage{PromptTokens: 10, CachedTokens: 10}); a != b || a <= 0 {
		t.Errorf("缓存数超过输入数时应按输入数算: %d 与 %d", a, b)
	}
	if got := p.Cost(Usage{}); got != 0 {
		t.Errorf("没有用量时不应产生费用: %d", got)
	}
	// 不满一个百万的用量向上取整。
	if got := p.Cost(Usage{PromptTokens: 1}); got != 1 {
		t.Errorf("1 个输入 token 应记 1 积分: %d", got)
	}
	// 推理 token 已经包含在输出 token 里，不单独计费。
	if got := p.Cost(Usage{CompletionTokens: 1_000_000, ReasoningTokens: 400_000}); got != 8000 {
		t.Errorf("推理 token 不应重复计费: %d", got)
	}
}
