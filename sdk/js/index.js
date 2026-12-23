// Self-initializing ESM facade over the we-local wasm SDK.
// Loads ./welocal.wasm and ./wasm_exec.js next to this file by default; see sdk/js/README.md.

const DEFAULT_WASM_URL = new URL("./welocal.wasm", import.meta.url);
const DEFAULT_WASM_EXEC_URL = new URL("./wasm_exec.js", import.meta.url);

let runtimePromise;
const modulePromises = new Map();

function resolveURL(value, fallback) {
  if (value === undefined || value === null) return fallback;
  return value instanceof URL ? value : new URL(value, import.meta.url);
}

function isNode() {
  return typeof process !== "undefined" && !!process.versions?.node;
}

async function importBuiltin(name) {
  return await import(/* @vite-ignore */ "node:" + name);
}

async function setupNodeGlobals() {
  if (!isNode()) return;
  globalThis.fs ??= await importBuiltin("fs");
  globalThis.path ??= await importBuiltin("path");
  if (!globalThis.TextEncoder || !globalThis.TextDecoder) {
    const util = await importBuiltin("util");
    globalThis.TextEncoder ??= util.TextEncoder;
    globalThis.TextDecoder ??= util.TextDecoder;
  }
  if (!globalThis.performance) {
    globalThis.performance = (await importBuiltin("perf_hooks")).performance;
  }
}

async function installNodeWebRTCPolyfill() {
  if (!isNode() || globalThis.RTCPeerConnection) return;
  const polyfillUrl = new URL("./wrtc-polyfill.js", import.meta.url);
  const { installNodeWebRTCPolyfill: install } = await import(/* @vite-ignore */ polyfillUrl.href);
  if (!install()) {
    console.warn(
      "we-local: optional dependency wrtc is not installed; profiles requiring WebRTC direct transport will be rejected in Node (install wrtc or use a relay_only profile)",
    );
  }
}

async function readFileBytes(url) {
  const fs = globalThis.fs;
  if (fs?.promises?.readFile) {
    return await fs.promises.readFile(url);
  }
  if (fs?.readFile) {
    return await new Promise((resolve, reject) => {
      fs.readFile(url, (err, data) => (err ? reject(err) : resolve(data)));
    });
  }
  throw new Error(`we-local: cannot read ${url}: fs is not available`);
}

async function ensureRuntime(wasmExecUrl) {
  if (!runtimePromise) {
    runtimePromise = (async () => {
      await setupNodeGlobals();
      await installNodeWebRTCPolyfill();
      if (!globalThis.Go) {
        await import(wasmExecUrl.href);
      }
      const Go = globalThis.Go;
      if (typeof Go !== "function") {
        throw new Error(`we-local: ${wasmExecUrl} did not define Go`);
      }
      return Go;
    })().catch((err) => {
      runtimePromise = undefined;
      throw err;
    });
  }
  return await runtimePromise;
}

async function compileWasm(url) {
  if (url.protocol === "file:") {
    return await WebAssembly.compile(await readFileBytes(url));
  }
  const resp = await fetch(url);
  if (!resp.ok) {
    throw new Error(`we-local: failed to load ${url}: ${resp.status} ${resp.statusText}`);
  }
  if (typeof WebAssembly.compileStreaming === "function") {
    try {
      return await WebAssembly.compileStreaming(resp.clone());
    } catch (_) {
      // Fall back to arrayBuffer for servers not sending application/wasm.
    }
  }
  return await WebAssembly.compile(await resp.arrayBuffer());
}

async function loadModule(url) {
  const key = url.href;
  let p = modulePromises.get(key);
  if (!p) {
    p = compileWasm(url).catch((err) => {
      modulePromises.delete(key);
      throw err;
    });
    modulePromises.set(key, p);
  }
  return await p;
}

export async function create(config, wasmUrl, wasmExecUrl) {
  const Go = await ensureRuntime(resolveURL(wasmExecUrl, DEFAULT_WASM_EXEC_URL));
  const module = await loadModule(resolveURL(wasmUrl, DEFAULT_WASM_URL));
  const go = new Go();
  const resume = go._resume.bind(go);
  go._resume = () => {
    if (!go.exited) resume();
  };
  const instance = await WebAssembly.instantiate(module, go.importObject);
  const init = { config, result: null };
  globalThis.__welocalInit = init;
  try {
    go.run(instance);
  } finally {
    globalThis.__welocalInit = undefined;
  }
  const exited = go._exitPromise;
  if (exited && typeof exited.then === "function") {
    exited.then(() => {
      for (const id of go._scheduledTimeouts?.values() ?? []) clearTimeout(id);
      go._scheduledTimeouts?.clear();
    });
  }
  if (!init.result) {
    throw new Error("we-local: wasm did not initialize");
  }
  return await init.result;
}

export default { create };
