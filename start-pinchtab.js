const { spawn } = require("node:child_process");
const { readFileSync, existsSync } = require("node:fs");
const { createConnection } = require("node:net");
const path = require("node:path");

const ROOT = __dirname;
const CONFIG_PATH = path.join(ROOT, ".pinchtab", "config.json");

function isPortListening(port) {
  return new Promise((resolve) => {
    const socket = createConnection({ host: "127.0.0.1", port });
    const finish = (result) => {
      socket.destroy();
      resolve(result);
    };
    socket.setTimeout(1000, () => finish(false));
    socket.once("connect", () => finish(true));
    socket.once("error", () => finish(false));
  });
}

async function main() {
  if (!existsSync(CONFIG_PATH)) {
    throw new Error(`找不到 PinchTab 配置：${CONFIG_PATH}`);
  }
  const config = JSON.parse(readFileSync(CONFIG_PATH, "utf8"));
  const port = Number(config?.server?.port || 9877);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error(`PinchTab 端口无效：${config?.server?.port}`);
  }

  if (await isPortListening(port)) {
    console.log(`PinchTab 已在运行：http://127.0.0.1:${port}`);
    return;
  }

  console.log(`启动 PinchTab：${CONFIG_PATH}`);
  console.log("请保持此窗口运行；关闭窗口会停止服务。");
  const child = spawn("pinchtab", ["server"], {
    cwd: ROOT,
    env: {
      ...process.env,
      PINCHTAB_CONFIG: CONFIG_PATH,
    },
    shell: process.platform === "win32",
    stdio: "inherit",
  });

  const forwardSignal = (signal) => {
    if (!child.killed) child.kill(signal);
  };
  process.once("SIGINT", () => forwardSignal("SIGINT"));
  process.once("SIGTERM", () => forwardSignal("SIGTERM"));
  child.once("error", (error) => {
    console.error(`PinchTab 启动失败：${error.message}`);
    process.exitCode = 1;
  });
  child.once("exit", (code, signal) => {
    if (signal) {
      process.exitCode = 0;
      return;
    }
    process.exitCode = code ?? 1;
  });
}

main().catch((error) => {
  console.error(error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
});
