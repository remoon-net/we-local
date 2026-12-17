//go:build js && wasm

package main

import (
	"errors"
	"fmt"
	"syscall/js"
)

func newPromise() (p, resolve, reject js.Value) {
	var executor js.Func
	executor = js.FuncOf(func(this js.Value, args []js.Value) any {
		resolve, reject = args[0], args[1]
		return nil
	})
	p = js.Global().Get("Promise").New(executor)
	executor.Release()
	return p, resolve, reject
}

func promise(fn func() (js.Value, error)) js.Value {
	p, resolve, reject := newPromise()
	go func() {
		defer func() {
			if r := recover(); r != nil {
				reject.Invoke(jsError(fmt.Errorf("wellnet: panic: %v", r)))
			}
		}()
		v, err := fn()
		if err != nil {
			reject.Invoke(jsError(err))
			return
		}
		resolve.Invoke(v)
	}()
	return p
}

func jsError(err error) js.Value {
	return js.Global().Get("Error").New(err.Error())
}

func jsErrorToErr(v js.Value) error {
	if v.IsUndefined() || v.IsNull() {
		return errors.New("wellnet: js error")
	}
	if msg := v.Get("message"); !msg.IsUndefined() && msg.Type() == js.TypeString {
		return errors.New(msg.String())
	}
	return errors.New(v.String())
}
