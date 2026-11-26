package main

import (
	"bufio"
	"encoding/json"
	"os"

	"staleconnlab/internal/events"
)

// dumpEvents 把事件流写成 JSONL，每行一个事件，便于 jq / 脚本离线分析。
func dumpEvents(store *events.Store, path string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := bufio.NewWriter(f)
	enc := json.NewEncoder(w)
	for _, e := range store.All() {
		if err := enc.Encode(e); err != nil {
			return err
		}
	}
	return w.Flush()
}
