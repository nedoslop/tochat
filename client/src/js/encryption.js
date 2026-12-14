// Per-chat encryption widget logic.
//
// Encryption is end-to-end and scoped to one chat at a time: Alice↔Bob
// and Alice↔Carol can each have their own key. There is no global
// encryption setting — everything here operates on `state.currentPeer`.

import { refreshLanDiscovery } from "./lan.js";
import { invoke } from "./api.js";

let qrTimer;
let cameraStream;
let qrExpiresAt = 0;
let qrGeneration = 0;

function readQrKey(value) {
  const match = /^tochat-psk:v1:(\d+):([0-9a-f]{64})$/i.exec(value);
  if (!match || Number(match[1]) <= Math.floor(Date.now() / 1000)) return null;
  return match[2];
}

function stopQrMedia() {
  qrGeneration++;
  clearInterval(qrTimer);
  qrTimer = undefined;
  qrExpiresAt = 0;
  document.getElementById("enc-qr-view").hidden = true;
  const qrImage = document.getElementById("enc-qr-image");
  if (qrImage) qrImage.removeAttribute("src");
  const video = document.getElementById("enc-qr-video");
  if (cameraStream) cameraStream.getTracks().forEach((track) => track.stop());
  cameraStream = undefined;
  if (video) video.srcObject = null;
  const scanner = document.getElementById("enc-qr-scanner");
  if (scanner) scanner.hidden = true;
}

import { state, NOTES_PEER, displayName } from "./state.js";

export function encIcon(method) {
  return method === "none" ? "🔓" : "🔒";
}

/**
 * Refresh the encryption badge in the chat header for `peer` (defaults
 * to the current chat). Passing null/undefined just resets the icon.
 */
export async function refreshEncryptionStatus(peer = state.currentPeer) {
  const btn = document.getElementById("enc-btn");
  if (peer === null || peer === undefined) {
    if (btn) {
      btn.textContent = "🔓";
      btn.title = "Encryption: no chat selected";
    }
    return { method: "none", has_secret: false };
  }
  try {
    const info = await invoke("get_encryption", { peer });
    if (btn) {
      btn.textContent = encIcon(info.method);
      btn.title =
        (peer === NOTES_PEER ? "Notes" : displayName(peer)) +
        " — encryption: " +
        info.method;
    }
    return info;
  } catch (_) {
    return { method: "none", has_secret: false };
  }
}

export async function openEncPanel() {
  if (state.currentPeer === null) return;
  const peer = state.currentPeer;
  const info = await refreshEncryptionStatus(peer);

  const methodSel = document.getElementById("enc-method");
  methodSel.value = info.method;

  const secretRow = document.getElementById("enc-secret-row");
  secretRow.hidden = info.method === "none";

  const secretInput = document.getElementById("enc-secret");
  secretInput.value = "";
  const secretHint = document.getElementById("enc-secret-hint");
  const genBtn = document.getElementById("enc-gen");

  if (info.method === "pre_shared_key") {
    secretInput.placeholder = info.has_secret
      ? "(unchanged)"
      : "64 hex characters";
    secretHint.textContent =
      "Both sides must use the same 64-character hex key.";
    genBtn.hidden = false;
  } else if (info.method === "shared_password") {
    secretInput.placeholder = info.has_secret
      ? "(unchanged)"
      : "shared password";
    secretHint.textContent =
      "Both sides must use the same password. Only affects new messages.";
    genBtn.hidden = true;
  } else {
    secretInput.placeholder = "secret";
    secretHint.textContent = "Both sides must use the same secret.";
    genBtn.hidden = true;
  }

  const hint = document.getElementById("enc-hint");
  hint.textContent = "";
  hint.className = "hint";

  // Show which chat this applies to.
  const title = document.getElementById("enc-title");
  if (title) {
    const label = peer === NOTES_PEER ? "Notes" : displayName(peer);
    title.textContent = "Encryption — " + label;
  }

  document.getElementById("enc-qr-tools").hidden = info.method !== "pre_shared_key";
  stopQrMedia();
  document.getElementById("enc-panel").hidden = false;
}

export function closeEncPanel() {
  stopQrMedia();
  document.getElementById("enc-panel").hidden = true;
}

export async function applyEncryption() {
  if (state.currentPeer === null) return;
  const peer = state.currentPeer;
  const method = document.getElementById("enc-method").value;
  const raw = document.getElementById("enc-secret").value;
  const secret = raw ? raw : null;
  const hint = document.getElementById("enc-hint");

  try {
    await invoke("set_encryption", { peer, method, secret });
    if (state.currentPeer === peer) refreshLanDiscovery();
    await refreshEncryptionStatus(peer);
    hint.className = "hint success";
    hint.textContent = "Applied.";
    setTimeout(closeEncPanel, 600);
  } catch (e) {
    hint.className = "hint error";
    hint.textContent = String(e);
  }
}

export async function generatePsk() {
  try {
    const key = await invoke("generate_psk");
    document.getElementById("enc-secret").value = key;
  } catch (_) {
    /* ignore */
  }
}

export async function showPskQr() {
  const hint = document.getElementById("enc-qr-hint");
  const key = document.getElementById("enc-secret").value.trim();
  if (!/^[0-9a-f]{64}$/i.test(key)) {
    hint.textContent = "Enter a valid 64-character key first.";
    return;
  }
  stopQrMedia();
  try {
    const lifetime = Number(document.getElementById("enc-qr-lifetime").value);
    qrExpiresAt = Date.now() + lifetime * 1000;
    const payload = `tochat-psk:v1:${Math.floor(qrExpiresAt / 1000)}:${key}`;
    const svg = await invoke("generate_psk_qr_svg", { payload });
    document.getElementById("enc-qr-image").src = "data:image/svg+xml," + encodeURIComponent(svg);
    const view = document.getElementById("enc-qr-view");
    const countdown = document.getElementById("enc-qr-countdown");
    view.hidden = false;
    const update = () => {
      const remaining = Math.max(0, Math.ceil((qrExpiresAt - Date.now()) / 1000));
      countdown.textContent = remaining ? `QR expires in ${remaining}s` : "QR expired";
      if (!remaining) stopQrMedia();
    };
    update();
    qrTimer = setInterval(update, 1000);
  } catch (error) {
    hint.textContent = String(error);
  }
}

export async function scanPskQr() {
  const hint = document.getElementById("enc-qr-hint");
  if (!("BarcodeDetector" in window)) {
    document.getElementById("enc-qr-file").click();
    hint.textContent = "Choose an image containing a QR code.";
    return;
  }
  try {
    stopQrMedia();
    const generation = qrGeneration;
    cameraStream = await navigator.mediaDevices.getUserMedia({ video: { facingMode: "environment" } });
    if (generation !== qrGeneration) { cameraStream.getTracks().forEach((track) => track.stop()); return; }
    const video = document.getElementById("enc-qr-video");
    video.srcObject = cameraStream;
    await video.play();
    document.getElementById("enc-qr-scanner").hidden = false;
    const detector = new BarcodeDetector({ formats: ["qr_code"] });
    hint.textContent = "Point the camera at the other device's QR code.";
    const scan = async () => {
      if (generation !== qrGeneration || !cameraStream) return;
      try {
        const [result] = await detector.detect(video);
        const key = result && readQrKey(result.rawValue);
        if (key) {
          document.getElementById("enc-secret").value = key;
          document.getElementById("enc-method").value = "pre_shared_key";
          document.getElementById("enc-secret-row").hidden = false;
          hint.textContent = "Key scanned. Select Apply to use it.";
          stopQrMedia();
          return;
        }
      } catch (_) {}
      if (generation === qrGeneration) requestAnimationFrame(scan);
    };
    requestAnimationFrame(scan);
  } catch (error) {
    hint.textContent = `Camera unavailable. ${error}`;
  }
}

export async function scanPskQrFile(file) {
  const hint = document.getElementById("enc-qr-hint");
  try {
    const bytes = new Uint8Array(await file.arrayBuffer());
    let binary = "";
    for (let offset = 0; offset < bytes.length; offset += 0x8000) {
      binary += String.fromCharCode(...bytes.subarray(offset, offset + 0x8000));
    }
    const payload = await invoke("scan_psk_qr_image", { imageBase64: btoa(binary) });
    const key = readQrKey(payload);
    if (!key) throw new Error("This QR is invalid or has expired.");
    document.getElementById("enc-secret").value = key;
    document.getElementById("enc-method").value = "pre_shared_key";
    document.getElementById("enc-secret-row").hidden = false;
    hint.textContent = "Key scanned. Select Apply to use it.";
  } catch (error) { hint.textContent = String(error); }
}


export async function copyPskQrImage() {
  const hint = document.getElementById("enc-qr-hint");
  if (Date.now() >= qrExpiresAt) {
    hint.textContent = "Generate a QR code before copying it.";
    stopQrMedia();
    return;
  }
  try {
    if (!navigator.clipboard?.write || !window.ClipboardItem) {
      throw new Error("Image clipboard is unavailable in this app window.");
    }
    const image = document.getElementById("enc-qr-image");
    await image.decode();
    const canvas = document.createElement("canvas");
    canvas.width = image.naturalWidth;
    canvas.height = image.naturalHeight;
    canvas.getContext("2d").drawImage(image, 0, 0);
    const png = await new Promise((resolve, reject) =>
      canvas.toBlob((blob) => blob ? resolve(blob) : reject(new Error("Could not convert QR image.")), "image/png"),
    );
    await navigator.clipboard.write([new ClipboardItem({ "image/png": png })]);
    hint.textContent = "QR image copied.";
  } catch (error) {
    hint.textContent = `Could not copy QR image. ${error}`;
  }
}
