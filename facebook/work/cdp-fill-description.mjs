import fs from "node:fs";

const title = String(process.argv[2] || "");
const cdpPort = Number(process.argv[3] || 9882);
const pinchTabPort = Number(process.argv[4] || 9881);
const pinchTabTabId = String(process.argv[5] || "");
const pinchTabToken =
  process.env.PINCHTAB_API_TOKEN ||
  "5850633d4ab9816c4681b430789384c87f27a7695f1f2a44ab59cc6997768a93";

const cache = JSON.parse(fs.readFileSync("videos/source-cache.json", "utf8"));
const item = cache.items.find((entry) => entry.selection.title === title);
if (!item) throw new Error(`source cache title not found: ${title}`);
const description = `${item.selection.promotionText}\n\n${item.selection.promotionLink || ""}`.trim();

const selector = '[contenteditable="true"][role="textbox"]';
const clickResponse = await fetch(`http://127.0.0.1:${pinchTabPort}/action`, {
  method: "POST",
  headers: {
    Authorization: `Bearer ${pinchTabToken}`,
    "Content-Type": "application/json",
  },
  body: JSON.stringify({ kind: "click", selector, tabId: pinchTabTabId }),
});
if (!clickResponse.ok) {
  throw new Error(`PinchTab description click failed: ${await clickResponse.text()}`);
}

const targets = await fetch(`http://127.0.0.1:${cdpPort}/json/list`).then((response) =>
  response.json(),
);
const target = targets.find(
  (entry) => entry.type === "page" && /reels_composer/i.test(entry.url),
);
if (!target?.webSocketDebuggerUrl) throw new Error("reels composer CDP target not found");

const socket = new WebSocket(target.webSocketDebuggerUrl);
await new Promise((resolve, reject) => {
  socket.addEventListener("open", resolve, { once: true });
  socket.addEventListener("error", reject, { once: true });
});
let nextId = 0;
const pending = new Map();
socket.addEventListener("message", (event) => {
  const message = JSON.parse(String(event.data));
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
  await send("Input.insertText", { text: description });
  await new Promise((resolve) => setTimeout(resolve, 800));
  const result = await send("Runtime.evaluate", {
    expression: `(() => {
      const editor = [...document.querySelectorAll('[contenteditable="true"][role="textbox"]')]
        .find((element) => element.getClientRects().length > 0);
      return String(editor?.innerText || '');
    })()`,
    returnByValue: true,
  });
  const actual = String(result.result?.value || "");
  console.log(
    JSON.stringify({
      ok: actual.includes(description),
      expectedLength: description.length,
      actualLength: actual.length,
      prefix: actual.slice(0, 160),
    }),
  );
} finally {
  socket.close();
}
