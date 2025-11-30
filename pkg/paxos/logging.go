package paxos

import (
	"log"
	"strings"
)

func lg(scope, id string, kv ...any) {
	var b strings.Builder
	b.WriteString("[")
	b.WriteString(scope)
	b.WriteString(" ")
	b.WriteString(id)
	b.WriteString("] ")
	for i := 0; i < len(kv); i += 2 {
		if i+1 < len(kv) {
			b.WriteString(kv[i].(string))
			b.WriteString("=")
			b.WriteString(anyToStr(kv[i+1]))
			if i+2 < len(kv) {
				b.WriteString(" ")
			}
		}
	}
	log.Println(b.String())
}

func anyToStr(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		if len(x) > 64 {
			return "<bytes>"
		}
		return string(x)
	default:
		return fmtAny(x)
	}
}
