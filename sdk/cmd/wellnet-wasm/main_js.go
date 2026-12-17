//go:build js && wasm

package main

import (
	"syscall/js"
	"time"
)

func main() {
	init := js.Global().Get("__wellnetInit")
	ready, resolve, reject := newPromise()
	init.Set("result", ready)

	h, err := newNode(init.Get("config"))
	if err != nil {
		reject.Invoke(jsError(err))
		return
	}
	resolve.Invoke(h.object)

	// Keep the runtime alive without tripping wasm's single-thread deadlock
	// check: a pending timer makes the scheduler pause and return to JS.
	go func() {
		for {
			time.Sleep(time.Hour)
		}
	}()
	<-h.exit
}
