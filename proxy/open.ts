#!/usr/bin/env node
/**
 * Open an existing account profile through a dynamically selected proxy region.
 *
 * Usage:
 *   node --experimental-strip-types open.ts --proxy=GB
 *   node --experimental-strip-types open.ts
 *
 * Module usage:
 *   import { openProxy } from "./open.ts";
 *   const result = await openProxy({ proxyCode: "SG", profileName: "account-profile" });
 */

import { randomInt } from "node:crypto";
import { access, readFile, writeFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  allocateLocalPort,
  closeChromeByCdp,
  launchChromeWithProxy,
  waitForCdp,
} from "./chrome.ts";
import {
  assertProxyPortListening,
  loadProxyRegions,
  selectProxyRegion,
} from "./regions.ts";
import type { ProxyRegion } from "./regions.ts";

export { assertProxyPortListening, loadProxyRegions, selectProxyRegion };
export { closeChromeByCdp };
export type { ProxyRegion };

const SCRIPT_DIR = path.dirname(fileURLToPath(import.meta.url));
const PROJECT_ROOT = path.resolve(SCRIPT_DIR, "..");
const RUNTIME_DIR = path.join(PROJECT_ROOT, ".pinchtab");
const CONFIG_PATH = path.join(RUNTIME_DIR, "config.json");
const SESSION_PATH = path.join(SCRIPT_DIR, "session.json");
const CHROME_LOG_PATH = path.join(RUNTIME_DIR, "chrome-launch.log");
const ACCOUNT_PROFILE_NAME = "email-account-register";

export interface ProfileSummary {
  id: string;
  name?: string;
  path?: string;
  [key: string]: unknown;
}

export interface RuntimeConfig {
  server?: {
    port?: string | number;
    token?: string;
    [key: string]: unknown;
  };
  browser?: {
    binary?: string;
    targets?: Record<string, unknown>;
    [key: string]: unknown;
  };
  profiles?: {
    baseDir?: string;
    [key: string]: unknown;
  };
  security?: {
    attach?: Record<string, unknown>;
    [key: string]: unknown;
  };
  browsers?: {
    default?: string;
    [key: string]: unknown;
  };
  [key: string]: unknown;
}

export interface InstanceSummary {
  id?: string;
  profileId?: string;
  profileName?: string;
  port?: string | number;
  url?: string;
  [key: string]: unknown;
}

export interface BrowserProcessRecord {
  profileId: string;
  profileName: string;
  cdpPort: number;
  proxyPort: number;
}

export interface RegisterSessionFile {
  browserProcesses?: BrowserProcessRecord[];
  [key: string]: unknown;
}

export interface OpenProxyOptions {
  proxyCode?: string;
  profileName?: string;
  configPath?: string;
  clashConfigPath?: string;
  sessionPath?: string;
}

export interface OpenProxyResult {
  ok: true;
  selected: {
    region: string;
    code: string;
    profileId: string;
    profileName: string;
    proxyPort: number;
    instanceUrl: string;
    actualProxy: string;
    cdpPort: number;
  };
  actualProxy: string;
  instance: InstanceSummary;
  cdpPort: number;
  session: string;
  server: string;
  proxyRegion: ProxyRegion;
  regions: ProxyRegion[];
}

async function fileExists(filePath: string): Promise<boolean> {
  try {
    await access(filePath);
    return true;
  } catch {
    return false;
  }
}

async function readJson<T>(filePath: string): Promise<T> {
  return JSON.parse((await readFile(filePath, "utf8")).replace(/^\uFEFF/, "")) as T;
}

function withAttachEnabled(config: RuntimeConfig): RuntimeConfig {
  return {
    ...config,
    security: {
      ...(config.security || {}),
      attach: {
        ...(config.security?.attach || {}),
        enabled: true,
      },
    },
  };
}

async function request<T>(
  baseUrl: string,
  token: string,
  route: string,
  init: RequestInit = {},
): Promise<T> {
  const response = await fetch(`${baseUrl}${route}`, {
    ...init,
    headers: {
      Authorization: `Bearer ${token}`,
      "Content-Type": "application/json",
      ...(init.headers || {}),
    },
    signal: AbortSignal.timeout(20_000),
  });
  const text = await response.text();
  let body: unknown = text;
  try {
    body = text ? JSON.parse(text) : {};
  } catch {
    // Keep plain-text errors.
  }
  if (!response.ok) {
    throw new Error(
      `PinchTab ${init.method || "GET"} ${route} 失败 (${response.status})：${text}`,
    );
  }
  return body as T;
}

async function profileIsRunning(
  baseUrl: string,
  token: string,
  profileId: string,
): Promise<boolean> {
  try {
    const instance = await request<{ port?: string | number; status?: string }>(
      baseUrl,
      token,
      `/profiles/${encodeURIComponent(profileId)}/instance`,
    );
    return !!instance.port &&
      !["stopped", "error", "exited"].includes(String(instance.status || ""));
  } catch {
    return false;
  }
}

export async function openProxy(
  options: OpenProxyOptions = {},
): Promise<OpenProxyResult> {
  const configPath = options.configPath || CONFIG_PATH;
  const sessionPath = options.sessionPath || SESSION_PATH;
  const profileName = options.profileName || ACCOUNT_PROFILE_NAME;
  if (!(await fileExists(configPath))) {
    throw new Error(`找不到 PinchTab 配置：${configPath}`);
  }

  const regions = await loadProxyRegions(options.clashConfigPath);
  const originalConfig = await readJson<RuntimeConfig>(configPath);
  const runtimeConfig = withAttachEnabled(originalConfig);
  const configJson = `${JSON.stringify(runtimeConfig, null, 2)}\n`;
  await writeFile(configPath, configJson, "utf8");

  const port = Number(runtimeConfig.server?.port || 9877);
  const token = String(runtimeConfig.server?.token || "");
  if (!token) throw new Error("PinchTab 配置缺少 server.token");
  const baseUrl = `http://127.0.0.1:${port}`;

  try {
    await request<Record<string, unknown>>(baseUrl, token, "/health");
  } catch {
    throw new Error(
      `PinchTab 尚未运行：${baseUrl}。请先启动 PinchTab 后重试`,
    );
  }

  const existing = await request<ProfileSummary[]>(baseUrl, token, "/profiles");
  let accountProfile = existing.find(
    (item) => String(item.name || "") === profileName,
  );
  if (!accountProfile) {
    accountProfile = await request<ProfileSummary>(baseUrl, token, "/profiles", {
      method: "POST",
      body: JSON.stringify({
        name: profileName,
        description: "Account profile with dynamically selected proxy egress",
      }),
    });
  }

  const requestedCode = String(options.proxyCode || "").trim().toUpperCase();
  const proxyRegion = requestedCode
    ? regions.find((region) => region.code === requestedCode)
    : regions[randomInt(0, regions.length)];
  if (!proxyRegion) {
    throw new Error(
      `未知代理地区：${requestedCode}。可选：${regions
        .map((item) => item.code)
        .join(" / ")}`,
    );
  }
  await selectProxyRegion(proxyRegion.code);
  await assertProxyPortListening(proxyRegion.port, proxyRegion.name);
  const selectedProfile = {
    region: proxyRegion.name,
    code: proxyRegion.code,
    profileId: accountProfile.id,
    profileName: accountProfile.name || accountProfile.id,
    proxyPort: proxyRegion.port,
  };

  const previousSession = (await fileExists(sessionPath))
    ? await readJson<RegisterSessionFile>(sessionPath)
    : {};
  const ownedBrowsers = previousSession.browserProcesses || [];
  const existingInstances = await request<InstanceSummary[]>(baseUrl, token, "/instances");
  for (const browser of ownedBrowsers) {
    const oldInstance = existingInstances.find(
      (item) =>
        item.profileId === browser.profileId ||
        item.profileName === browser.profileName,
    );
    if (oldInstance?.id) {
      await request(
        baseUrl,
        token,
        `/instances/${encodeURIComponent(oldInstance.id)}/stop`,
        { method: "POST", body: "{}" },
      ).catch(() => undefined);
    }
    await closeChromeByCdp(browser.cdpPort);
  }

  if (await profileIsRunning(baseUrl, token, selectedProfile.profileId)) {
    await request(
      baseUrl,
      token,
      `/profiles/${encodeURIComponent(selectedProfile.profileId)}/stop`,
      { method: "POST", body: "{}" },
    );
  }

  const chromeBinary = String(runtimeConfig.browser?.binary || "");
  const profilesBaseDir = String(runtimeConfig.profiles?.baseDir || "");
  if (!chromeBinary || !profilesBaseDir) {
    throw new Error("PinchTab 配置缺少 browser.binary 或 profiles.baseDir");
  }
  const profilePath = String(
    accountProfile.path || path.join(profilesBaseDir, selectedProfile.profileId),
  );
  const cdpPort = await allocateLocalPort();
  launchChromeWithProxy({
    binary: chromeBinary,
    profilePath,
    cdpPort,
    region: proxyRegion,
    headed: true,
    logPath: CHROME_LOG_PATH,
  });
  await waitForCdp(cdpPort);

  let instance: InstanceSummary;
  try {
    instance = await request<InstanceSummary>(baseUrl, token, "/instances/attach", {
      method: "POST",
      body: JSON.stringify({
        name: selectedProfile.profileName,
        cdpUrl: `http://127.0.0.1:${cdpPort}`,
        browser: "chrome",
      }),
    });
  } catch (error) {
    await closeChromeByCdp(cdpPort);
    const message = error instanceof Error ? error.message : String(error);
    if (message.includes("(403)")) {
      throw new Error(
        "PinchTab 当前实例尚未启用 attach。请重启 PinchTab 后重试",
      );
    }
    throw error;
  }

  const expectedProxy = `http://127.0.0.1:${proxyRegion.port}`;
  const browserProcess: BrowserProcessRecord = {
    profileId: selectedProfile.profileId,
    profileName: selectedProfile.profileName,
    cdpPort,
    proxyPort: proxyRegion.port,
  };
  await writeFile(
    sessionPath,
    `${JSON.stringify(
      {
        generatedAt: new Date().toISOString(),
        selected: {
          ...selectedProfile,
          instanceUrl: instance.url || `http://127.0.0.1:${instance.port}`,
          actualProxy: expectedProxy,
          cdpPort,
        },
        proxyRegion,
        regions,
        browserProcesses: [browserProcess],
      },
      null,
      2,
    )}\n`,
    "utf8",
  );
  return {
    ok: true,
    selected: {
      ...selectedProfile,
      instanceUrl: instance.url || `http://127.0.0.1:${instance.port}`,
      actualProxy: expectedProxy,
      cdpPort,
    },
    actualProxy: expectedProxy,
    instance,
    cdpPort,
    session: sessionPath,
    server: baseUrl,
    proxyRegion,
    regions,
  };
}

function readCliProxyCode(argv = process.argv.slice(2)): string | undefined {
  const proxyArg = argv.find(
    (arg) => arg.startsWith("--proxy=") || arg.startsWith("--region="),
  );
  return proxyArg?.split("=").slice(1).join("=").trim() || undefined;
}

async function main(): Promise<void> {
  const result = await openProxy({ proxyCode: readCliProxyCode() });
  const {
    region,
    code,
    profileId,
    profileName,
    proxyPort,
  } = result.selected;
  console.log(
    JSON.stringify(
      {
        ok: true,
        selected: {
          region,
          code,
          profileId,
          profileName,
          proxyPort,
        },
        actualProxy: result.actualProxy,
        instance: result.instance,
        session: result.session,
        server: result.server,
      },
      null,
      2,
    ),
  );
}

if (
  process.argv[1] &&
  path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)
) {
  main().catch((error) => {
    console.error(error instanceof Error ? error.message : String(error));
    process.exitCode = 1;
  });
}
