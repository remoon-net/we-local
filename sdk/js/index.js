// Self-initializing ESM facade over the well-net wasm SDK.
// Loads ./wellnet.wasm and ./wasm_exec.js next to this file by default; see sdk/js/README.md.

const DEFAULT_WASM_URL = new URL("./wellnet.wasm", import.meta.url);
const DEFAULT_WASM_EXEC_URL = new URL("./wasm_exec.js", import.meta.url);

let initPromise;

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
  throw new Error(`well-net: cannot read ${url}: fs is not available`);
}

async function instantiateWasm(url, importObject) {
  if (url.protocol === "file:") {
    const { instance } = await WebAssembly.instantiate(await readFileBytes(url), importObject);
    return instance;
  }
  const resp = await fetch(url);
  if (!resp.ok) {
    throw new Error(`well-net: failed to load ${url}: ${resp.status} ${resp.statusText}`);
  }
  if (typeof WebAssembly.instantiateStreaming === "function") {
    try {
      const { instance } = await WebAssembly.instantiateStreaming(resp.clone(), importObject);
      return instance;
    } catch (_) {
      // Fall back to arrayBuffer for servers not sending application/wasm.
    }
  }
  const { instance } = await WebAssembly.instantiate(await resp.arrayBuffer(), importObject);
  return instance;
}

async function init(wasmUrl, wasmExecUrl) {
  if (globalThis.WellNet) return globalThis.WellNet;
  if (!initPromise) {
    initPromise = (async () => {
      await setupNodeGlobals();
      if (!globalThis.Go) {
        await import(wasmExecUrl.href);
      }
      const Go = globalThis.Go;
      if (typeof Go !== "function") {
        throw new Error(`well-net: ${wasmExecUrl} did not define Go`);
      }
      const go = new Go();
      const instance = await instantiateWasm(wasmUrl, go.importObject);
      const run = go.run(instance);
      let runErr;
      if (run && typeof run.catch === "function") {
        run.catch((err) => {
          runErr = err;
        });
      }
      for (let i = 0; !globalThis.WellNet; i++) {
        if (runErr) throw runErr;
        if (i > 1000) throw new Error("well-net: wasm exited before registering WellNet");
        await new Promise((resolve) => setTimeout(resolve, 0));
      }
      return globalThis.WellNet;
    })().catch((err) => {
      initPromise = undefined;
      throw err;
    });
  }
  return initPromise;
}

export async function create(config, wasmUrl, wasmExecUrl) {
  const api = await init(
    resolveURL(wasmUrl, DEFAULT_WASM_URL),
    resolveURL(wasmExecUrl, DEFAULT_WASM_EXEC_URL),
  );
  return await api.create(config);
}

export default { create };
