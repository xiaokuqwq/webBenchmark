package network

// Family 限制目标解析出来的地址族。
// 双栈环境里一条地址族可能通但极慢（实测某 VPS 到 Cloudflare 的 IPv6 只有
// 15 KB/s，IPv4 有 514 Mbps），而 Go 默认优先 IPv6，量出来会差几个数量级。
type Family int

const (
	FamilyAny Family = iota
	FamilyIPv4
	FamilyIPv6
)

func (f Family) String() string {
	switch f {
	case FamilyIPv4:
		return "IPv4"
	case FamilyIPv6:
		return "IPv6"
	default:
		return "any"
	}
}

// FamilyHint 在目标没有所需地址族时给出下一步怎么做。
func FamilyHint(f Family) string {
	if f == FamilyIPv6 {
		return "drop -6 to use the default IPv4"
	}
	return "add -6 if the target is IPv6 only"
}
