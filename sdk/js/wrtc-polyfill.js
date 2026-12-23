// Node.js has no WebRTC globals; pion's js/wasm build reads window.RTCPeerConnection.
// Loads the optional `wrtc` package and installs its globals so Node can use direct transport.

import { createRequire } from "node:module";

export function installNodeWebRTCPolyfill() {
  if (globalThis.RTCPeerConnection) return true;
  let wrtc;
  try {
    wrtc = createRequire(import.meta.url)("wrtc");
  } catch (_) {
    return false;
  }
  if (globalThis.window === undefined) {
    globalThis.window = globalThis;
  }
  for (const key of Object.keys(wrtc)) {
    if (!(key in globalThis)) globalThis[key] = wrtc[key];
  }
  return true;
}
