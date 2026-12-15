import { invoke } from "./api.js";

export function escapeHtml(text) {
  const div = document.createElement("div");
  div.textContent = text;
  return div.innerHTML;
}

let toastTimer = null;

const ERROR_MESSAGES = {
  unauthorized: "Sign-in failed. Check the server address and account details.",
  conflict: "That username is already taken.",
  "invalid credentials": "Username or password is incorrect.",
  "invalid password": "Password is incorrect.",
  "unknown user": "That account could not be found.",
  "server disconnected": "The server connection was lost. Reconnecting…",
  "request failed": "The request could not be completed. Check your connection and try again.",
};

export function formatError(error) {
  let message = error instanceof Error ? error.message : String(error ?? "");
  for (let attempt = 0; attempt < 2; attempt++) {
    const trimmed = message.trim();
    if (!trimmed.startsWith("{") && !trimmed.startsWith("\"{")) break;
    try {
      const parsed = JSON.parse(trimmed);
      if (typeof parsed === "string") message = parsed;
      else if (parsed && typeof parsed === "object") {
        const detail = parsed.message ?? parsed.msg ?? parsed.error_description ?? parsed.error;
        if (typeof detail === "string") {
          const mapped = ERROR_MESSAGES[detail.toLowerCase()];
          message = mapped ?? detail;
        } else message = "The request could not be completed. Check your connection and try again.";
      }
    } catch (_) {
      break;
    }
  }
  message = message.replace(/^Error:\s*/i, "").trim();
  if (!message || message.startsWith("{") || message.startsWith("[")) {
    return "The request could not be completed. Check your connection and try again.";
  }
  return message;
}

export function toast(text, ms = 3500) {
  const t = document.getElementById("toast");
  if (!t) return;
  t.textContent = formatError(text);
  t.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => {
    t.hidden = true;
  }, ms);
}

export function nowMs() {
  return Date.now();
}

const AVATAR_COLORS = [
  "#6366f1",
  "#8b5cf6",
  "#ec4899",
  "#f43f5e",
  "#f59e0b",
  "#10b981",
  "#06b6d4",
  "#3b82f6",
  "#84cc16",
  "#ef4444",
];

export function avatarColor(name) {
  const s = name || "";
  let h = 0;
  for (let i = 0; i < s.length; i++) h = (h * 31 + s.charCodeAt(i)) | 0;
  return AVATAR_COLORS[Math.abs(h) % AVATAR_COLORS.length];
}

export function initial(name) {
  const t = (name || "").trim();
  return t ? t.charAt(0).toUpperCase() : "?";
}

export function formatTime(ts) {
  return new Date(ts).toLocaleTimeString([], {
    hour: "2-digit",
    minute: "2-digit",
  });
}

export function formatDate(ts) {
  return new Date(ts).toLocaleDateString();
}

/** Human-readable byte size. */
export function formatBytes(n) {
  if (!n || n < 0) return "";
  const units = ["B", "KB", "MB", "GB", "TB", "PB"];
  let i = 0;
  while (n >= 1024 && i < units.length - 1) {
    n /= 1024;
    i++;
  }
  return `${n.toFixed(n < 10 && i > 0 ? 1 : 0)} ${units[i]}`;
}

/** mm:ss for the custom audio player. */
export function formatDuration(seconds) {
  if (!isFinite(seconds) || seconds < 0) return "0:00";
  const m = Math.floor(seconds / 60);
  const s = Math.floor(seconds % 60);
  return `${m}:${String(s).padStart(2, "0")}`;
}

/** Escapes a string for use inside a CSS attribute selector. */
export function cssEscape(s) {
  if (window.CSS && typeof window.CSS.escape === "function")
    return window.CSS.escape(s);
  return String(s).replace(/["\\]/g, "\\$&");
}

/**
 * Parses a media/file payload. New payloads use JSON:
 *   {"name": "...", "size": 1234, "data": "data:..."}
 * Old payloads (or plain data URLs) fall back gracefully.
 *
 * `name` is `null` when no explicit name was stored — callers choose a
 * sensible default based on the message kind.
 */
export function parseFilePayload(payload) {
  try {
    const v = JSON.parse(payload);
    if (v && typeof v === "object" && (typeof v.data === "string" || v.streamed === true)) {
      return {
        name: typeof v.name === "string" && v.name ? v.name : null,
        size: typeof v.size === "number" ? v.size : null,
        data: typeof v.data === "string" ? v.data : "",
        streamed: v.streamed === true,
      };
    }
  } catch (_) {}
  return { name: null, size: null, data: payload };
}

/** Approximate decoded size (bytes) of a base64 data URL. */
export function dataUrlBytes(dataUrl) {
  const idx = dataUrl.indexOf(",");
  if (idx < 0) return 0;
  const b64 = dataUrl.slice(idx + 1);
  const len = b64.length;
  const pad = b64.endsWith("==") ? 2 : b64.endsWith("=") ? 1 : 0;
  return Math.max(0, Math.floor((len * 3) / 4) - pad);
}

/**
 * Reads the file extension from a `data:` URL's MIME type.
 * Returns e.g. "png" for "data:image/png;base64,...".
 */
export function extFromDataUrl(dataUrl) {
  const m = /^data:([^;,]+)[;,]/.exec(dataUrl || "");
  if (!m) return null;
  const mime = m[1].toLowerCase();
  const map = {
    "image/png": "png",
    "image/jpeg": "jpg",
    "image/jpg": "jpg",
    "image/gif": "gif",
    "image/webp": "webp",
    "image/bmp": "bmp",
    "image/svg+xml": "svg",
    "audio/mpeg": "mp3",
    "audio/mp3": "mp3",
    "audio/wav": "wav",
    "audio/x-wav": "wav",
    "audio/ogg": "ogg",
    "audio/webm": "webm",
    "audio/mp4": "m4a",
    "audio/aac": "aac",
    "audio/flac": "flac",
  };
  if (map[mime]) return map[mime];
  const slash = mime.indexOf("/");
  if (slash > 0) return mime.slice(slash + 1).replace(/[^a-z0-9]/g, "");
  return null;
}

/**
 * Native download via Tauri's save dialog. Falls back to a plain
 * `<a download>` anchor if the Tauri command isn't available.
 */
export async function downloadDataUrl(dataUrl, filename) {
  try {
    await invoke("save_data_url", {
      dataUrl,
      suggestedName: filename || "download",
    });
    return true;
  } catch (e) {
    console.warn("[downloadDataUrl] native save failed, falling back:", e);
    try {
      const a = document.createElement("a");
      a.href = dataUrl;
      a.download = filename || "download";
      a.rel = "noopener";
      document.body.appendChild(a);
      a.click();
      document.body.removeChild(a);
      return true;
    } catch (e2) {
      console.error("[downloadDataUrl] fallback failed:", e2);
      return false;
    }
  }
}
