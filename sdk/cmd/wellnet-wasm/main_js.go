//go:build js && wasm

package main

import (
	"syscall/js"
	"time"
)

var (
	connectFunc js.Func
	listenFunc  js.Func
)

func main() {
	connectFunc = js.FuncOf(connect)
	listenFunc = js.FuncOf(listen)

	api := js.Global().Get("Object").New()
	api.Set("connect", connectFunc)
	api.Set("listen", listenFunc)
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
