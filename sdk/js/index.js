// Thin ESM facade over the well-net wasm SDK (globalThis.WellNet).
// Load wellnet.wasm and wasm_exec.js first; see sdk/js/README.md.
const api = () => {
  if (!globalThis.WellNet) {
    throw new Error('well-net: load wellnet.wasm and wasm_exec.js first');
  }
  return globalThis.WellNet;
};

export function create(config) {
  return api().create(config);
}

export default { create };
