import { access, readFile } from "node:fs/promises";
import { createConnection } from "node:net";
import path from "node:path";

export const DYNAMIC_PROXY_PORT = 17901;
const DYNAMIC_SELECTOR_NAME = "Browser-Dynamic";
const CLASH_MAIN_CONFIG_PATH = path.join(
  process.env.APPDATA || "",
  "io.github.clash-neo",
  "config.yaml",
);

export const DEFAULT_CLASH_CONFIG_PATH =
  process.env.CLASH_NEO_CONFIG ||
  path.join(
    process.env.APPDATA || "",
    "io.github.clash-neo",
    "clash-verge.yaml",
  );

const REGION_META: Record<
  string,
  { name: string; locale: string; timezone: string }
> = {
  HK: { name: "香港", locale: "zh-HK", timezone: "Asia/Hong_Kong" },
  TW: { name: "台湾", locale: "zh-TW", timezone: "Asia/Taipei" },
  JP: { name: "日本", locale: "ja-JP", timezone: "Asia/Tokyo" },
  US: { name: "美国", locale: "en-US", timezone: "America/Los_Angeles" },
  SG: { name: "新加坡", locale: "en-SG", timezone: "Asia/Singapore" },
  GB: { name: "英国", locale: "en-GB", timezone: "Europe/London" },
  KR: { name: "韩国", locale: "ko-KR", timezone: "Asia/Seoul" },
  RU: { name: "俄罗斯", locale: "ru-RU", timezone: "Europe/Moscow" },
  MY: { name: "马来西亚", locale: "ms-MY", timezone: "Asia/Kuala_Lumpur" },
  TR: { name: "土耳其", locale: "tr-TR", timezone: "Europe/Istanbul" },
  AR: { name: "阿根廷", locale: "es-AR", timezone: "America/Argentina/Buenos_Aires" },
  IN: { name: "印度", locale: "en-IN", timezone: "Asia/Kolkata" },
  FR: { name: "法国", locale: "fr-FR", timezone: "Europe/Paris" },
};

export interface ProxyRegion {
  code: string;
  name: string;
  port: number;
  countryISO: string;
  locale: string;
  timezone: string;
}

export class ProxyPortNotReadyError extends Error {
  readonly code = "PROXY_PORT_NOT_READY";

  constructor(message: string) {
    super(message);
    this.name = "ProxyPortNotReadyError";
  }
}

function readYamlScalar(raw: string, key: string): string | undefined {
  const match = raw.match(new RegExp(`^${key}:\\s*(.*?)\\s*$`, "m"));
  if (!match) return undefined;
  const value = match[1].trim();
  if (
    (value.startsWith('"') && value.endsWith('"')) ||
    (value.startsWith("'") && value.endsWith("'"))
  ) {
    return value.slice(1, -1);
  }
  return value || undefined;
}

async function changeClashSelector(
  selectorName: string,
  targetName: string,
): Promise<void> {
  const mainConfig = await readFile(CLASH_MAIN_CONFIG_PATH, "utf8").catch(() => "");
  const secret = readYamlScalar(mainConfig, "secret") || "";
  const pipePath =
    readYamlScalar(mainConfig, "external-controller-pipe") ||
    "\\\\.\\pipe\\clash-neo-mihomo";
  const body = JSON.stringify({ name: targetName });
  const request = [
    `PUT /proxies/${encodeURIComponent(selectorName)} HTTP/1.1`,
    "Host: localhost",
    `Authorization: Bearer ${secret}`,
    "Content-Type: application/json",
    `Content-Length: ${Buffer.byteLength(body)}`,
    "Connection: close",
    "",
    body,
  ].join("\r\n");

  const response = await new Promise<string>((resolve, reject) => {
    const socket = createConnection({ path: pipePath });
    const chunks: Buffer[] = [];
    const timer = setTimeout(() => {
      socket.destroy();
      reject(new Error("Clash 控制接口超时"));
    }, 5_000);
    socket.once("connect", () => socket.write(request));
    socket.on("data", (chunk) => chunks.push(Buffer.from(chunk)));
    socket.once("error", (error) => {
      clearTimeout(timer);
      reject(error);
    });
    socket.once("end", () => {
      clearTimeout(timer);
      resolve(Buffer.concat(chunks).toString("utf8"));
    });
  });
  const status = Number(response.split("\r\n", 1)[0]?.split(" ")[1] || 0);
  if (![200, 204].includes(status)) {
    const errorBody = response.split("\r\n\r\n").slice(1).join("\r\n\r\n").trim();
    throw new Error(
      `Clash 切换出口失败（${status || "无响应"}）：${errorBody || targetName}`,
    );
  }
}

export async function selectProxyRegion(code: string): Promise<void> {
  const normalizedCode = code.trim().toUpperCase();
  if (!normalizedCode) throw new Error("代理地区代码不能为空");
  await changeClashSelector(
    DYNAMIC_SELECTOR_NAME,
    `Browser-${normalizedCode}`,
  );
}

async function fileExists(filePath: string): Promise<boolean> {
  try {
    await access(filePath);
    return true;
  } catch {
    return false;
  }
}

export async function loadProxyRegions(
  clashConfigPath = DEFAULT_CLASH_CONFIG_PATH,
): Promise<ProxyRegion[]> {
  if (!(await fileExists(clashConfigPath))) {
    throw new Error(`找不到 Clash Neo 运行配置：${clashConfigPath}`);
  }
  const lines = (await readFile(clashConfigPath, "utf8")).split(/\r?\n/);
  const listeners: Array<{ code: string; port: number; groupCode?: string }> = [];
  let inListeners = false;
  let current: { code: string; port?: number; groupCode?: string } | undefined;

  const flush = (): void => {
    if (current?.port) {
      listeners.push({
        code: current.code,
        port: current.port,
        groupCode: current.groupCode,
      });
    }
    current = undefined;
  };

  for (const line of lines) {
    if (!inListeners) {
      if (/^listeners\s*:/.test(line)) inListeners = true;
      continue;
    }
    if (/^[A-Za-z0-9_-]+\s*:/.test(line)) {
      flush();
      break;
    }
    const nameMatch = line.match(/^\s*-\s*name:\s*browser-([a-z0-9-]+)\s*$/i);
    if (nameMatch) {
      flush();
      current = { code: nameMatch[1].toUpperCase() };
      continue;
    }
    if (!current) continue;
    const portMatch = line.match(/^\s+port:\s*(\d+)\s*$/);
    if (portMatch) current.port = Number(portMatch[1]);
    const groupMatch = line.match(/^\s+proxy:\s*Browser-([A-Z0-9]+)\s*$/i);
    if (groupMatch) current.groupCode = groupMatch[1].toUpperCase();
  }
  flush();

  const regions: ProxyRegion[] = [];
  for (const listener of listeners) {
    if (
      listener.groupCode &&
      listener.groupCode !== listener.code &&
      listener.groupCode !== "DYNAMIC"
    ) {
      continue;
    }
    const meta = REGION_META[listener.code] || {
      name: listener.code,
      locale: "en-US",
      timezone: "UTC",
    };
    regions.push({
      code: listener.code,
      name: meta.name,
      port: listener.port,
      countryISO: listener.code,
      locale: meta.locale,
      timezone: meta.timezone,
    });
  }
  if (regions.length === 0) {
    throw new Error(
      `Clash Neo 配置中未发现 browser-* 地区监听：${clashConfigPath}`,
    );
  }
  return regions;
}

export async function assertProxyPortListening(
  port: number,
  regionName: string,
): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    const socket = createConnection({ host: "127.0.0.1", port });
    const timer = setTimeout(() => {
      socket.destroy();
      reject(
        new ProxyPortNotReadyError(
          `${regionName}代理端口 ${port} 未监听，请先启动 Clash Neo 后重试`,
        ),
      );
    }, 2_000);
    socket.once("connect", () => {
      clearTimeout(timer);
      socket.destroy();
      resolve();
    });
    socket.once("error", () => {
      clearTimeout(timer);
      reject(
        new ProxyPortNotReadyError(
          `${regionName}代理端口 ${port} 未监听，请先启动 Clash Neo 后重试`,
        ),
      );
    });
  });
}
