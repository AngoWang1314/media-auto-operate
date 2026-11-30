import path from "node:path";

const cdpPort = Number(process.argv[2] || 9882);
const filePath = path.resolve(process.argv[3] || "");
const pinchTabPort = Number(process.argv[4] || 9881);
const pinchTabTabId = String(process.argv[5] || "");
const pinchTabToken =
  process.env.PINCHTAB_API_TOKEN ||
  "5850633d4ab9816c4681b430789384c87f27a7695f1f2a44ab59cc6997768a93";
if (!filePath) throw new Error("missing file path");

const targets = await fetch(`http://127.0.0.1:${cdpPort}/json/list`)
  .then((response) => response.json())
  .then((items) => items.filter((item) => item.type === "page"));
const target = targets.find((item) => /reels_composer/i.test(item.url));
if (!target?.webSocketDebuggerUrl) {
  throw new Error(`reels composer target not found: ${JSON.stringify(targets)}`);
}

const socket = new WebSocket(target.webSocketDebuggerUrl);
await new Promise((resolve, reject) => {
  socket.addEventListener("open", resolve, { once: true });
  socket.addEventListener("error", reject, { once: true });
});

let nextId = 0;
const pending = new Map();
let chooserResolve;
const chooserOpened = new Promise((resolve) => {
  chooserResolve = resolve;
});

socket.addEventListener("message", (event) => {
  const message = JSON.parse(String(event.data));
  if (message.method === "Page.fileChooserOpened") {
    chooserResolve?.(message.params || {});
    return;
  }
  if (!message.id || !pending.has(message.id)) return;
  const { resolve, reject } = pending.get(message.id);
  pending.delete(message.id);
  if (message.error) reject(new Error(message.error.message || "CDP command failed"));
  else resolve(message.result || {});
});

function send(method, params = {}) {
  const id = ++nextId;
  return new Promise((resolve, reject) => {
    pending.set(id, { resolve, reject });
    socket.send(JSON.stringify({ id, method, params }));
  });
}

try {
  await send("Page.enable");
  await send("DOM.enable");
  await send("Runtime.enable");
  await send("Page.bringToFront");
  await send("Page.setInterceptFileChooserDialog", { enabled: true });
  if (!pinchTabTabId) throw new Error("missing PinchTab tab id");
  const marked = await send("Runtime.evaluate", {
    expression: `(() => {
      const controls = [...document.querySelectorAll('button, [role="button"]')];
      const button = controls.find((element) => {
        const iconPath = element.querySelector('svg path');
        return iconPath &&
          String(iconPath.getAttribute('d') || '').startsWith('M3.613 1.176') &&
          element.getClientRects().length > 0;
      });
      if (!button) return false;
      button.setAttribute('data-codex-add-video', '1');
      return true;
    })()`,
    returnByValue: true,
  });
  if (!marked.result?.value) throw new Error("Add Video icon button not found");
  const clickRequest = fetch(`http://127.0.0.1:${pinchTabPort}/action`, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${pinchTabToken}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify({
      kind: "click",
      selector: '[data-codex-add-video="1"]',
      tabId: pinchTabTabId,
    }),
  }).then(async (response) => {
    const body = await response.text();
    if (!response.ok) throw new Error(`PinchTab click failed (${response.status}): ${body}`);
  });

  const chooser = await Promise.race([
    chooserOpened,
    new Promise((_, reject) =>
      setTimeout(() => reject(new Error("file chooser event timeout")), 5000),
    ),
  ]);
  const backendNodeId = Number(chooser.backendNodeId || 0);
  if (!backendNodeId) throw new Error("file chooser has no backendNodeId");
  await send("DOM.setFileInputFiles", { files: [filePath], backendNodeId });
  await clickRequest.catch(() => {});
  console.log(JSON.stringify({ ok: true, backendNodeId, filePath }));
} finally {
  await send("Page.setInterceptFileChooserDialog", { enabled: false }).catch(() => {});
  socket.close();
}
