// Thin ESM facade over the well-net wasm SDK (globalThis.WellNet).
// Load wellnet.wasm and wasm_exec.js first; see docs/design.md.
const api = () => {
  if (!globalThis.WellNet) {
    throw new Error('well-net: load wellnet.wasm and wasm_exec.js first');
  }
  return globalThis.WellNet;
};

export function connect(config) {
  return api().connect(config);
}

export function listen(config) {
  return api().listen(config);
}

export default { connect, listen };
