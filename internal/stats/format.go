package stats

import (
	"fmt"
	"math"
	"strings"
)

// ShortText 把可能带换行的错误压成一行并截断，避免撑坏状态栏。
func ShortText(s string, limit int) string {
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	if len(s) > limit {
		return s[:limit] + "..."
	}
	return s
}

func ReadableBytes(bytes float64) (expression string) {
	sizes := []string{"B", "KB", "MB", "GB", "TB", "PB", "EB", "ZB", "YB"}
	if bytes <= 0 || math.IsNaN(bytes) || math.IsInf(bytes, 0) {
		return "0B"
	}
	i := int(math.Floor(math.Log(bytes) / math.Log(1024)))
	// 小于 1 的值会算出负数下标，NaN/Inf 会算出难以置信的下标，都必须夹住。
	if i < 0 {
		i = 0
	}
	if i >= len(sizes) {
		i = len(sizes) - 1
	}
	return fmt.Sprintf("%.3f%s", bytes/math.Pow(1024, float64(i)), sizes[i])
}
