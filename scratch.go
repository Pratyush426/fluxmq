package main

import (
	"fmt"
	"github.com/fluxmq/fluxmq/internal/storage"
)

func main() {
	l, err := storage.OpenLog("data/testlog", 0, 0)
	if err != nil {
		panic(err)
	}
	off, err := l.Append(1234, []byte("key"), []byte("value"))
	if err != nil {
		panic(err)
	}
	fmt.Printf("Appended at offset: %d\n", off)
	
	recs, err := l.ReadBatch(0, 10)
	if err != nil {
		panic(err)
	}
	fmt.Printf("Read %d records\n", len(recs))
	for _, r := range recs {
		fmt.Printf(" - %d: %s\n", r.Offset, string(r.Value))
	}
}
