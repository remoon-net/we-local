//go:build js && wasm

package main

import (
	"syscall/js"
	"time"
)

var createFunc js.Func

func main() {
	createFunc = js.FuncOf(create)

	api := js.Global().Get("Object").New()
	api.Set("create", createFunc)
	js.Global().Set("WellNet", api)

	// Keep the runtime alive without tripping wasm's single-thread deadlock
	// check: a pending timer makes the scheduler pause and return to JS.
	go func() {
		for {
			time.Sleep(time.Hour)
		}
	}()
	select {}
}
