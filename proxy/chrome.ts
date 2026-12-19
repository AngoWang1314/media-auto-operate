import { spawn } from "node:child_process";
import { closeSync, openSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import type { ProxyRegion } from "./regions.ts";

async function sleep(ms: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, ms));
}

export async function allocateLocalPort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      const port = typeof address === "object" && address ? address.port : 0;
      server.close((error) => (error ? reject(error) : resolve(port)));
    });
  });
}

export async function waitForCdp(port: number): Promise<void> {
  for (let attempt = 0; attempt < 75; attempt += 1) {
    try {
      const response = await fetch(`http://127.0.0.1:${port}/json/version`, {
        signal: AbortSignal.timeout(1_000),
      });
      if (response.ok) return;
    } catch {
      // Chrome is still starting.
    }
    await sleep(200);
  }
  throw new Error(`Chrome CDP 未在端口 ${port} 就绪`);
}

export async function closeChromeByCdp(port: number): Promise<void> {
  try {
    const response = await fetch(`http://127.0.0.1:${port}/json/version`, {
      signal: AbortSignal.timeout(2_000),
    });
    if (!response.ok) return;
    const version = (await response.json()) as { webSocketDebuggerUrl?: string };
    if (!version.webSocketDebuggerUrl) return;
    await new Promise<void>((resolve) => {
      const timeout = setTimeout(resolve, 1_500);
      const socket = new WebSocket(version.webSocketDebuggerUrl!);
      socket.addEventListener("open", () => {
        socket.send(JSON.stringify({ id: 1, method: "Browser.close" }));
        setTimeout(resolve, 300);
      });
      socket.addEventListener("close", () => {
        clearTimeout(timeout);
        resolve();
      });
      socket.addEventListener("error", () => {
        clearTimeout(timeout);
        resolve();
      });
    });
  } catch {
    // The browser is already closed or its CDP port is no longer owned by us.
  }
}

export interface LaunchChromeWithProxyOptions {
  binary: string;
  profilePath: string;
  cdpPort: number;
  region: ProxyRegion;
  headed: boolean;
  logPath?: string;
}

export function launchChromeWithProxy(
  options: LaunchChromeWithProxyOptions,
): void {
  const { binary, profilePath, cdpPort, region, headed, logPath } = options;
  let logFd: number | undefined;
  let stdio: "ignore" | ["ignore", number, number] = "ignore";
  if (logPath) {
    writeFileSync(
      logPath,
      `[${new Date().toISOString()}] launch ${profilePath} via ${region.port}\n`,
      "utf8",
    );
    logFd = openSync(logPath, "a");
    stdio = ["ignore", logFd, logFd];
  }

  const child = spawn(
    binary,
    [
      `--user-data-dir=${profilePath}`,
      `--remote-debugging-port=${cdpPort}`,
      `--proxy-server=http://127.0.0.1:${region.port}`,
      "--proxy-bypass-list=localhost;127.0.0.1;::1",
      ...(headed ? [] : ["--headless=new"]),
      "--disable-default-apps",
      "--disable-dev-shm-usage",
      "--disable-prompt-on-repost",
      "--metrics-recording-only",
      "--disable-background-timer-throttling",
      "--disable-session-crashed-bubble",
      "--disable-client-side-phishing-detection",
      "--noerrdialogs",
      "--enable-automation=false",
      "--disable-blink-features=AutomationControlled",
      "--use-mock-keychain",
      "--no-first-run",
      "--disable-renderer-backgrounding",
      "--disable-sync",
      "--safebrowsing-disable-auto-update",
      "--password-store=basic",
      "--window-size=2560,1440",
      "--disable-background-networking",
      "--enable-features=NetworkService,NetworkServiceInProcess",
      "--disable-backgrounding-occluded-windows",
      "--disable-breakpad",
      "--disable-hang-monitor",
      "--no-default-browser-check",
      "--disable-automation",
      "--disable-ipc-flooding-protection",
      "--enable-network-information-downlink-max",
      "--hide-crash-restore-bubble",
      "--force-color-profile=srgb",
      "--disable-metrics-reporting",
      "--disable-gpu",
      "--disable-extensions",
      "--disable-features=Translate,BlinkGenPropertyTrees",
      "about:blank",
    ],
    {
      detached: true,
      stdio,
      windowsHide: false,
    },
  );
  if (logFd !== undefined) closeSync(logFd);
  child.unref();
}
