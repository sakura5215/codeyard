package store

import (
	"crypto/rand"
	"encoding/base32"
	"fmt"
	"sync"
	"time"
)

// ID 是 26 位的标识，编码方式与 ULID 相同：前 10 个字符是毫秒时间戳，后 16 个字符是随机数。
//
// 用时间开头的理由：它按时间递增，作为 MySQL 主键时新行总是追加在索引末尾，写入最快；
// 按创建顺序列出任务时，直接按 ID 排序即可。
type ID string

// String 返回标识的文本形式。
func (id ID) String() string { return string(id) }

// IsValid 判断一个字符串是不是格式正确的标识：26 位，且每个字符都在字符表里。
func IsValid(s string) bool {
	if len(s) != 26 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if !stringsContains(alphabet, s[i]) {
			return false
		}
	}
	return true
}

func stringsContains(s string, c byte) bool {
	for i := 0; i < len(s); i++ {
		if s[i] == c {
			return true
		}
	}
	return false
}

// alphabet 是 ULID 的 32 进制字符表，去掉了容易看错的几个字母。
const alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

var encoding = base32.NewEncoding(alphabet).WithPadding(base32.NoPadding)

var (
	idMu     sync.Mutex
	lastMS   int64
	lastRand [10]byte
)

// NewID 生成一个新的标识。
func NewID() (ID, error) {
	var entropy [10]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return "", fmt.Errorf("store: 生成标识: %w", err)
	}
	return ID(NewIDAt(time.Now().UnixMilli(), entropy)), nil
}

// NewIDAt 按给定的时间戳和随机部分生成标识。
//
// 同一毫秒内第二次调用时，会在上一次的随机部分上加 1，保证生成的标识严格递增且不重复。
// 时钟回拨时同样按递增处理，所以标识的顺序永远和生成的先后一致。
func NewIDAt(ms int64, entropy [10]byte) string {
	idMu.Lock()
	defer idMu.Unlock()
	var r [10]byte
	copy(r[:], entropy[:])
	if ms <= lastMS {
		// 同一毫秒或时钟回拨：在上一个标识的随机部分上加 1。
		ms = lastMS
		r = lastRand
		for i := 9; i >= 0; i-- {
			r[i]++
			if r[i] != 0 {
				break
			}
		}
	}
	lastMS, lastRand = ms, r

	// 整体是 16 个字节：6 个字节的毫秒时间戳，接着 10 个字节随机数，共 128 位。
	// 编码成 26 个字符、每个字符 5 位，共 130 位，所以在最前面补 2 个零。
	var raw [16]byte
	raw[0] = byte(ms >> 40)
	raw[1] = byte(ms >> 32)
	raw[2] = byte(ms >> 24)
	raw[3] = byte(ms >> 16)
	raw[4] = byte(ms >> 8)
	raw[5] = byte(ms)
	copy(raw[6:], r[:])
	var out [26]byte
	for i := 0; i < 26; i++ {
		out[i] = alphabet[bitsAt(&raw, 5*i, 5)]
	}
	return string(out[:])
}

// bitsAt 取出从 start 位（从最高位数起，前两位是补的零）开始的 n 位。
func bitsAt(raw *[16]byte, start, n int) byte {
	var v byte
	for i := 0; i < n; i++ {
		bit := start + i - 2 // 去掉前面补的两个零
		if bit < 0 {
			v <<= 1
			continue
		}
		v = v<<1 | raw[bit/8]>>(7-uint(bit%8))&1
	}
	return v
}
