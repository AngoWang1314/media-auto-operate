#!/usr/bin/env node
/**
 * Short-drama discovery, creative download, and Facebook Page publishing.
 *
 * This script intentionally uses PinchTab's local HTTP API. Credentials are sent
 * in request bodies, not command-line arguments, so they do not appear in the
 * process list or shell history.
 */

import { spawn, execFileSync, type ChildProcess } from "node:child_process";
import { createWriteStream } from "node:fs";
import {
  access,
  appendFile,
  copyFile,
  link,
  mkdir,
  open,
  readFile,
  readdir,
  rename,
  stat,
  unlink,
  writeFile,
} from "node:fs/promises";
import { constants as fsConstants } from "node:fs";
import { createHash, createHmac, randomInt } from "node:crypto";
import path from "node:path";
import { Readable, Transform } from "node:stream";
import { pipeline } from "node:stream/promises";
import { fileURLToPath } from "node:url";

const SCRIPT_DIR = path.dirname(fileURLToPath(import.meta.url));
const ACCOUNTS_PATH = path.join(SCRIPT_DIR, "accounts.json");
const HOMEPAGES_PATH = path.join(SCRIPT_DIR, "homepages.json");
const AUTOMATION_CONFIG_PATH = path.join(SCRIPT_DIR, "config.json");
const VIDEOS_DIR = path.join(SCRIPT_DIR, "videos");
const PUBLISHED_PATH = path.join(VIDEOS_DIR, "published.json");
const SOURCE_RESOURCE_CACHE_PATH = path.join(VIDEOS_DIR, "source-cache.json");
const PUBLISH_STATE_PATH = process.env.PINCHTAB_PUBLISH_STATE_PATH
  ? path.resolve(process.env.PINCHTAB_PUBLISH_STATE_PATH)
  : path.join(VIDEOS_DIR, "publish-state.json");
const SOURCE_PROFILE_PATH = path.join(SCRIPT_DIR, "source-profile.json");
const FACEBOOK_LOGO_PATH = path.join(SCRIPT_DIR, "logo.jpg");
const RUNTIME_DIR = path.join(SCRIPT_DIR, ".pinchtab");
const RUNTIME_CONFIG_PATH = path.join(RUNTIME_DIR, "config.json");
const PROFILE_INSTANCES_PATH = path.join(RUNTIME_DIR, "profile-instances.json");
const FACEBOOK_PAGES_CACHE_PATH = path.join(RUNTIME_DIR, "facebook-pages-cache.json");
const LOG_DIR = path.join(SCRIPT_DIR, "logs");

const WANG_HOME_URL = "https://haiwai.yd126.com/h5/next/abroad/home";
const BIGSPY_AD_LIBRARY_URL = "https://app.bigspy.com/zh/adspy/ad-library";
const FACEBOOK_HOME_URL = "https://www.facebook.com/";
const FACEBOOK_AUTH_TIMEOUT_MS = 120_000;
const FACEBOOK_HUMAN_VERIFICATION_POLL_MS = 3_000;
const FACEBOOK_HUMAN_VERIFICATION_TIMEOUT_MS = 60_000;
const FACEBOOK_HUMAN_VERIFICATION_LOG_INTERVAL_MS = 30_000;
const PROFILE_START_TIMEOUT_MS = 90_000;
const PERSISTED_INSTANCE_PROBE_TIMEOUT_MS = 12_000;
const BIGSPY_DETAIL_TIMEOUT_MS = 180_000;
const BIGSPY_RESULT_TIMEOUT_MS = 120_000;
const FACEBOOK_PAGES_URL =
  "https://www.facebook.com/pages/?category=your_pages&ref=bookmarks";
const FACEBOOK_PAGE_CREATE_URL =
  "https://www.facebook.com/pages/create/?ref_type=site_footer";

interface WangAccount {
  account: string;
  password: string;
}

interface FacebookAccount {
  username: string;
  password: string;
  "2fa"?: string;
  twoFactorSecret?: string;
  otpSecret?: string;
  needVerify?: boolean;
  profileId?: string;
  lastPublishedDate?: string;
  homepages?: HomepageDraft[];
}

interface AccountsFile {
  wangpaizhimei: WangAccount;
  bigspy: WangAccount;
  facebook: FacebookAccount[];
}

interface HomepageDraft {
  name: string;
  bio?: string;
  type?: string;
  sign?: string;
  id?: string;
  url?: string;
}

interface AutomationConfig {
  dramaSelectionCount: number;
  videosPerDrama: number;
  facebookPagesPerAccount: number;
  maxFacebookAccountProcesses: number;
}

interface DramaSelection {
  title: string;
  promotionText: string;
  promotionLink?: string;
  detailUrl: string;
}

interface DownloadedCreative {
  title: string;
  popularity: number;
  videoUrl: string;
  filePath: string;
  detailUrl?: string;
}

interface CachedSourceResource {
  selection: DramaSelection;
  creatives: DownloadedCreative[];
  cachedAt: string;
}

interface SourceResourceCacheFile {
  version: 1;
  updatedAt: string;
  items: CachedSourceResource[];
}

interface FacebookPage {
  id: string;
  name: string;
  url: string;
}

interface FacebookHumanVerificationState {
  inChallenge: boolean;
  readyForTwoFactor: boolean;
  kind: string;
  url: string;
}

interface PublishStateFile {
  published: Record<string, { publishedAt: string; title: string }>;
}

interface SourceProfileBinding {
  profileId: string;
  profileName: string;
  updatedAt: string;
}

interface ProfileSummary {
  id: string;
  name: string;
  [key: string]: unknown;
}

interface InstanceSummary {
  id: string;
  profileId?: string;
  port: string | number;
  url?: string;
  status?: string;
  [key: string]: unknown;
}

interface PersistedProfileInstance {
  profileId: string;
  profileName: string;
  instanceId?: string;
  port: string;
  url: string;
  updatedAt: string;
}

interface ProfileInstanceRegistry {
  instances: Record<string, PersistedProfileInstance>;
}

interface CliOptions {
  help: boolean;
  checkConfig: boolean;
  facebookCheck: boolean;
  facebookCheckAccount?: string;
  facebookProbeAccount?: string;
  prepareOnly: boolean;
  confirmPublish: boolean;
  startPinchTab: boolean;
  externalPinchTab: boolean;
  headed: boolean;
  manualLogin: boolean;
  port: number;
  maxDramaPages: number;
  maxResultPages: number;
  delayMinMs: number;
  delayMaxMs: number;
}

class AppError extends Error {
  readonly code: string;
  readonly details?: unknown;

  constructor(code: string, message: string, details?: unknown) {
    super(message);
    this.name = "AppError";
    this.code = code;
    this.details = details;
  }
}

class PinchTabHttpError extends AppError {
  readonly status: number;

  constructor(status: number, message: string, details?: unknown) {
    super("PINCHTAB_HTTP", message, details);
    this.name = "PinchTabHttpError";
    this.status = status;
  }
}

let logContext = "";

function setLogContext(value: string | undefined): void {
  logContext = cleanText(value || "");
}

function logPrefix(): string {
  const time = new Date().toLocaleTimeString("zh-CN", {
    hour12: false,
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    timeZone: "Asia/Shanghai",
  });
  return `[${time}]${logContext ? ` {${logContext}}` : ""} `;
}

function log(message: string): void {
  console.log(`${logPrefix()}${message}`);
}

function warn(message: string): void {
  console.warn(`${logPrefix()}WARN ${message}`);
}

function section(message: string): void {
  console.log(`\n${logPrefix()}== ${message} ==`);
}

function debug(message: string): void {
  if (process.env.PINCHTAB_DEBUG !== "1") return;
  console.log(`${logPrefix()}DEBUG ${message}`);
}

function isTransientPageContextError(error: unknown): boolean {
  const message = error instanceof Error ? error.message : String(error || "");
  return /context canceled|execution context was destroyed|cannot find context|navigating frame was detached|target closed while evaluating/i.test(
    message,
  );
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function jitter(options: CliOptions, scale = 1): Promise<void> {
  const low = Math.max(0, Math.round(options.delayMinMs * scale));
  const high = Math.max(low, Math.round(options.delayMaxMs * scale));
  await sleep(low + randomInt(0, high - low + 1));
}

function cleanText(value: unknown): string {
  return String(value ?? "")
    .replace(/\u00a0/g, " ")
    .replace(/[ \t]+/g, " ")
    .replace(/\n{3,}/g, "\n\n")
    .trim();
}

function normalizedTitle(value: string): string {
  return cleanText(value)
    .normalize("NFKC")
    .toLocaleLowerCase("en-US")
    .replace(/\s+/g, " ");
}

type TotpAlgorithm = "sha1" | "sha256" | "sha512";

export interface TotpParameters {
  secret: string;
  digits: number;
  periodSeconds: number;
  algorithm: TotpAlgorithm;
}

export function parseTotpParameters(value: string): TotpParameters {
  const raw = cleanText(value);
  if (!raw) {
    throw new AppError("TOTP_SECRET_EMPTY", "TOTP 密钥为空");
  }
  if (!/^otpauth:\/\//i.test(raw)) {
    return {
      secret: raw,
      digits: 6,
      periodSeconds: 30,
      algorithm: "sha1",
    };
  }

  let url: URL;
  try {
    url = new URL(raw);
  } catch {
    throw new AppError("TOTP_URI_INVALID", "otpauth URI 格式无效");
  }
  if (url.protocol !== "otpauth:" || url.host.toLocaleLowerCase() !== "totp") {
    throw new AppError(
      "TOTP_URI_UNSUPPORTED",
      "只支持 otpauth://totp/... 格式的 TOTP URI",
    );
  }

  const secret = cleanText(url.searchParams.get("secret") || "");
  const digits = Number(url.searchParams.get("digits") || 6);
  const periodSeconds = Number(url.searchParams.get("period") || 30);
  const algorithm = cleanText(url.searchParams.get("algorithm") || "SHA1")
    .toLocaleLowerCase("en-US") as TotpAlgorithm;
  if (!secret) {
    throw new AppError("TOTP_SECRET_EMPTY", "otpauth URI 中没有 secret");
  }
  if (!Number.isInteger(digits) || digits < 6 || digits > 8) {
    throw new AppError("TOTP_DIGITS_INVALID", "TOTP digits 必须在 6-8 之间");
  }
  if (!Number.isInteger(periodSeconds) || periodSeconds <= 0 || periodSeconds > 3600) {
    throw new AppError("TOTP_PERIOD_INVALID", "TOTP period 必须是 1-3600 秒");
  }
  if (!["sha1", "sha256", "sha512"].includes(algorithm)) {
    throw new AppError("TOTP_ALGORITHM_INVALID", `不支持的 TOTP 算法：${algorithm}`);
  }
  return { secret, digits, periodSeconds, algorithm };
}

export function decodeBase32Secret(secret: string): Buffer {
  const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
  const normalized = cleanText(secret)
    .replace(/[\s-]+/g, "")
    .replace(/=+$/g, "")
    .toLocaleUpperCase("en-US");
  if (!normalized || /[^A-Z2-7]/.test(normalized)) {
    throw new AppError("TOTP_SECRET_INVALID", "TOTP 密钥不是有效的 Base32");
  }

  const bytes: number[] = [];
  let buffer = 0;
  let bits = 0;
  for (const character of normalized) {
    buffer = ((buffer << 5) | alphabet.indexOf(character)) & 0xffff_ffff;
    bits += 5;
    if (bits >= 8) {
      bits -= 8;
      bytes.push((buffer >>> bits) & 0xff);
    }
  }
  return Buffer.from(bytes);
}

export function generateTotpAt(parameters: TotpParameters, timestampMs: number): string {
  const counter = Math.floor(timestampMs / 1000 / parameters.periodSeconds);
  const message = Buffer.alloc(8);
  message.writeBigUInt64BE(BigInt(counter));
  const digest = createHmac(parameters.algorithm, decodeBase32Secret(parameters.secret))
    .update(message)
    .digest();
  const offset = digest[digest.length - 1] & 0x0f;
  const binary =
    (((digest[offset] & 0x7f) << 24) |
      ((digest[offset + 1] & 0xff) << 16) |
      ((digest[offset + 2] & 0xff) << 8) |
      (digest[offset + 3] & 0xff)) >>>
    0;
  return String(binary % 10 ** parameters.digits).padStart(parameters.digits, "0");
}

export async function generateLocalTotp(value: string): Promise<string> {
  const parameters = parseTotpParameters(value);
  let timestampMs = Date.now();
  const elapsedSeconds = (timestampMs / 1000) % parameters.periodSeconds;
  const remainingSeconds = parameters.periodSeconds - elapsedSeconds;
  if (remainingSeconds < 2) {
    await sleep(Math.ceil((remainingSeconds + 0.1) * 1000));
    timestampMs = Date.now();
  }
  return generateTotpAt(parameters, timestampMs);
}

function safeFilename(value: string): string {
  const cleaned = cleanText(value)
    .replace(/[<>:"/\\|?*\u0000-\u001f]/g, "-")
    .replace(/\s+/g, " ")
    .replace(/[. ]+$/g, "")
    .slice(0, 180);
  return cleaned || "short-drama";
}

function parseArgs(argv: string[]): CliOptions {
  const options: CliOptions = {
    help: false,
    checkConfig: false,
    facebookCheck: false,
    prepareOnly: false,
    confirmPublish: false,
    startPinchTab: false,
    externalPinchTab: false,
    headed: true,
    manualLogin: true,
    port: Number(process.env.PINCHTAB_PORT || 9877),
    maxDramaPages: 100,
    maxResultPages: 1,
    delayMinMs: 350,
    delayMaxMs: 1200,
  };

  for (const arg of argv) {
    if (arg === "--help" || arg === "-h") options.help = true;
    else if (arg === "--check-config") options.checkConfig = true;
    else if (arg === "--facebook-check") options.facebookCheck = true;
    else if (arg.startsWith("--facebook-probe-uploader-account=")) {
      options.facebookProbeAccount = cleanText(
        arg.slice("--facebook-probe-uploader-account=".length),
      );
    }
    else if (arg.startsWith("--facebook-check-account=")) {
      options.facebookCheck = true;
      options.facebookCheckAccount = cleanText(arg.slice("--facebook-check-account=".length));
    }
    else if (arg === "--prepare-only") options.prepareOnly = true;
    else if (arg === "--start-pinchtab") options.startPinchTab = true;
    else if (arg === "--external-pinchtab") options.externalPinchTab = true;
    else if (arg === "--yes" || arg === "--confirm-publish") {
      options.confirmPublish = true;
    } else if (arg === "--headless") options.headed = false;
    else if (arg === "--headed") options.headed = true;
    else if (arg.startsWith("--port=")) options.port = Number(arg.slice(7));
    // Compatibility no-ops. Page top-up and visible-browser verification
    // waiting are enabled by default.
    else if (
      arg === "--facebook-pages-setup" ||
      arg === "--manual-login" ||
      arg.startsWith("--download-count=")
    ) {
      continue;
    }
    else if (arg.startsWith("--max-drama-pages=")) {
      options.maxDramaPages = Number(arg.slice(18));
    } else if (arg.startsWith("--max-result-pages=")) {
      options.maxResultPages = Number(arg.slice(19));
    } else if (arg.startsWith("--delay-min-ms=")) {
      options.delayMinMs = Number(arg.slice(15));
    } else if (arg.startsWith("--delay-max-ms=")) {
      options.delayMaxMs = Number(arg.slice(15));
    } else {
      throw new AppError("BAD_ARGUMENT", `未知参数：${arg}`);
    }
  }

  if (!Number.isInteger(options.port) || options.port < 1024 || options.port > 65535) {
    throw new AppError("BAD_ARGUMENT", "--port 必须是 1024-65535 之间的端口");
  }
  if (
    !Number.isInteger(options.maxDramaPages) ||
    options.maxDramaPages < 1 ||
    !Number.isInteger(options.maxResultPages) ||
    options.maxResultPages < 1
  ) {
    throw new AppError("BAD_ARGUMENT", "分页上限必须是正整数");
  }
  if (
    !Number.isFinite(options.delayMinMs) ||
    !Number.isFinite(options.delayMaxMs) ||
    options.delayMinMs < 0 ||
    options.delayMaxMs < options.delayMinMs
  ) {
    throw new AppError("BAD_ARGUMENT", "延迟范围无效");
  }
  if (options.facebookCheckAccount !== undefined && !options.facebookCheckAccount) {
    throw new AppError("BAD_ARGUMENT", "--facebook-check-account 必须指定账号");
  }
  if (options.facebookProbeAccount !== undefined && !options.facebookProbeAccount) {
    throw new AppError(
      "BAD_ARGUMENT",
      "--facebook-probe-uploader-account 必须指定账号",
    );
  }

  return options;
}

function printHelp(): void {
  console.log(`
短剧推广视频自动发布

用法:
  node --experimental-strip-types index.ts [options]

默认行为:
  只准备短剧文案和视频，不创建主页、不登录 Facebook、不发布。

开关:
  --prepare-only       明确只准备素材
  --start-pinchtab     独立启动并保持 PinchTab 管理服务
  --external-pinchtab  只复用已运行的 PinchTab，不自动启动
  --yes                允许创建主页、登录 Facebook 并发布（外部副作用）
  --confirm-publish    与 --yes 相同
  --check-config       仅检查配置和 PinchTab 环境
  --facebook-check     登录 Facebook，按 config.json 补齐主页并检查，不发布
  --facebook-check-account=<账号>
                       只登录并检查指定 Facebook 账号，不发布
  --facebook-probe-uploader-account=<账号>
                       逐个主页探测 Bulk upload 编辑器，不选择文件、不发布
  --headless           使用无头浏览器（首次登录不建议）
  --headed             使用有头浏览器（默认）
  --port=9877          PinchTab 管理服务端口
  --max-drama-pages=100
  --max-result-pages=1
  --delay-min-ms=350
  --delay-max-ms=1200
  -h, --help

发布是无操作，除非同时传入 --yes。建议先运行：
  node --experimental-strip-types index.ts --check-config
  node --experimental-strip-types index.ts --prepare-only
`);
}

async function readJson<T>(filePath: string): Promise<T> {
  const raw = await readFile(filePath, "utf8");
  try {
    return JSON.parse(raw.replace(/^\uFEFF/, "")) as T;
  } catch (error) {
    throw new AppError(
      "INVALID_JSON",
      `${path.basename(filePath)} 不是有效 JSON：${(error as Error).message}`,
    );
  }
}

async function writeJsonAtomic(filePath: string, value: unknown): Promise<void> {
  await mkdir(path.dirname(filePath), { recursive: true });
  const temporary = `${filePath}.${process.pid}.${Date.now()}.tmp`;
  await writeFile(temporary, `${JSON.stringify(value, null, 2)}\n`, "utf8");
  await rename(temporary, filePath);
}

async function fileExists(filePath: string): Promise<boolean> {
  try {
    await access(filePath, fsConstants.F_OK);
    return true;
  } catch {
    return false;
  }
}

async function validateConfig(requireFacebookPlan: boolean): Promise<{
  accounts: AccountsFile;
  homepages: HomepageDraft[];
  published: string[];
  automation: AutomationConfig;
}> {
  const accounts = await readJson<AccountsFile>(ACCOUNTS_PATH);
  const homepages = await readJson<HomepageDraft[]>(HOMEPAGES_PATH);
  const publishedRaw = await readJson<unknown>(PUBLISHED_PATH);
  const automation = await readJson<AutomationConfig>(AUTOMATION_CONFIG_PATH);

  const positiveIntegerKeys: Array<keyof AutomationConfig> = [
    "dramaSelectionCount",
    "videosPerDrama",
    "facebookPagesPerAccount",
    "maxFacebookAccountProcesses",
  ];
  for (const key of positiveIntegerKeys) {
    if (!Number.isInteger(automation[key]) || automation[key] < 1) {
      throw new AppError(
        "BAD_AUTOMATION_CONFIG",
        `config.json 的 ${key} 必须是正整数`,
      );
    }
  }
  if (automation.dramaSelectionCount * automation.videosPerDrama > 50) {
    throw new AppError(
      "BAD_AUTOMATION_CONFIG",
      "config.json 中 dramaSelectionCount × videosPerDrama 不能超过 50",
    );
  }

  if (!accounts.wangpaizhimei?.account || !accounts.wangpaizhimei.password) {
    throw new AppError("BAD_CONFIG", "accounts.json 缺少 wangpaizhimei.account/password");
  }
  if (!accounts.bigspy?.account || !accounts.bigspy.password) {
    throw new AppError("BAD_CONFIG", "accounts.json 缺少 bigspy.account/password");
  }
  if (!Array.isArray(accounts.facebook) || accounts.facebook.length === 0) {
    throw new AppError("BAD_CONFIG", "accounts.json 的 facebook 必须是非空数组");
  }
  const boundProfiles = new Map<string, string>();
  for (const [index, account] of accounts.facebook.entries()) {
    if (!account.username || !account.password) {
      throw new AppError(
        "BAD_CONFIG",
        `accounts.json 第 ${index + 1} 个 Facebook 账号缺少 username/password`,
      );
    }
    if (account.profileId) {
      const owner = boundProfiles.get(account.profileId);
      if (owner && owner !== account.username) {
        throw new AppError(
          "DUPLICATE_FACEBOOK_PROFILE",
          `Facebook 账号 ${owner} 和 ${account.username} 不能共用 profileId ${account.profileId}`,
        );
      }
      boundProfiles.set(account.profileId, account.username);
    }
  }
  if (!Array.isArray(publishedRaw) || !publishedRaw.every((item) => typeof item === "string")) {
    throw new AppError("BAD_CONFIG", "videos/published.json 必须是字符串数组");
  }

  const validHomepages = Array.isArray(homepages)
    ? homepages.filter((item) => cleanText(item?.name))
    : [];
  if (await fileExists(SOURCE_PROFILE_PATH)) {
    const binding = await readJson<SourceProfileBinding>(SOURCE_PROFILE_PATH);
    if (!cleanText(binding.profileId) || !cleanText(binding.profileName)) {
      throw new AppError(
        "BAD_SOURCE_PROFILE",
        "source-profile.json 必须包含非空的 profileId 和 profileName",
      );
    }
  }
  if (requireFacebookPlan && validHomepages.length < automation.facebookPagesPerAccount) {
    throw new AppError(
      "HOMEPAGES_INSUFFICIENT",
      `homepages.json 至少需要 ${automation.facebookPagesPerAccount} 个 name 非空的主页配置`,
    );
  }
  if (requireFacebookPlan) {
    if (!(await fileExists(FACEBOOK_LOGO_PATH))) {
      throw new AppError("FACEBOOK_LOGO_MISSING", `找不到主页 Logo 文件：${FACEBOOK_LOGO_PATH}`);
    }
    const logoInfo = await stat(FACEBOOK_LOGO_PATH);
    if (!logoInfo.isFile() || logoInfo.size === 0) {
      throw new AppError("FACEBOOK_LOGO_INVALID", `主页 Logo 文件无效：${FACEBOOK_LOGO_PATH}`);
    }
  }

  return {
    accounts,
    homepages: validHomepages,
    published: publishedRaw.map(cleanText).filter(Boolean),
    automation,
  };
}

async function resolvePinchTabBinary(): Promise<string> {
  const explicit = process.env.PINCHTAB_BIN;
  if (explicit) {
    await access(explicit, fsConstants.X_OK);
    return explicit;
  }

  const candidates: string[] = [];
  const executableName =
    process.platform === "win32" ? "pinchtab-windows-amd64.exe" : "pinchtab";

  if (process.platform === "win32") {
    try {
      const paths = execFileSync("where.exe", ["pinchtab"], {
        encoding: "utf8",
        windowsHide: true,
      })
        .split(/\r?\n/)
        .map((item) => item.trim())
        .filter(Boolean);
      for (const commandPath of paths) {
        const packageRoot = path.join(path.dirname(commandPath), "node_modules", "pinchtab");
        const managedRoot = path.join(packageRoot, ".managed-bin");
        try {
          for (const version of await readdir(managedRoot)) {
            candidates.push(path.join(managedRoot, version, executableName));
          }
        } catch {
          // Try the next location.
        }
      }
    } catch {
      // Fall through to PATH-based launch below.
    }
  }

  const globalRoot = path.join(path.dirname(process.execPath), "node_modules", "pinchtab");
  try {
    for (const version of await readdir(path.join(globalRoot, ".managed-bin"))) {
      candidates.push(path.join(globalRoot, ".managed-bin", version, executableName));
    }
  } catch {
    // Ignore.
  }

  for (const candidate of candidates) {
    try {
      await access(candidate, fsConstants.X_OK);
      return candidate;
    } catch {
      // Continue.
    }
  }

  if (process.platform !== "win32") return "pinchtab";
  throw new AppError(
    "PINCHTAB_NOT_FOUND",
    "未找到 PinchTab 可执行文件。请安装 pinchtab，或设置 PINCHTAB_BIN。",
  );
}

function discoverChromeBinary(): string {
  const explicit = process.env.CHROME_BIN;
  if (explicit && path.isAbsolute(explicit)) return explicit;

  const candidates =
    process.platform === "win32"
      ? [
          "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe",
          "C:\\Program Files (x86)\\Google\\Chrome\\Application\\chrome.exe",
          path.join(
            process.env.LOCALAPPDATA || "",
            "Google",
            "Chrome",
            "Application",
            "chrome.exe",
          ),
        ]
      : process.platform === "darwin"
        ? ["/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"]
        : ["/usr/bin/google-chrome", "/usr/bin/google-chrome-stable", "/usr/bin/chromium"];

  for (const candidate of candidates) {
    try {
      execFileSync(candidate, ["--version"], {
        encoding: "utf8",
        windowsHide: true,
        timeout: 5000,
        stdio: ["ignore", "pipe", "ignore"],
      });
      return candidate;
    } catch {
      // Try next.
    }
  }

  throw new AppError(
    "CHROME_NOT_FOUND",
    "未找到 Google Chrome。请安装 Chrome 或设置 CHROME_BIN。",
  );
}

function renderRuntimeConfig(
  port: number,
  token: string,
  headed: boolean,
  chromeBinary: string,
): Record<string, unknown> {
  return {
    configVersion: "0.8.0",
    server: {
      bind: "127.0.0.1",
      port: String(port),
      stateDir: path.join(RUNTIME_DIR, "state"),
      token,
    },
    browser: {
      binary: chromeBinary,
      extraFlags: "--disable-gpu",
    },
    profiles: {
      baseDir: path.join(RUNTIME_DIR, "profiles"),
      defaultProfile: "default",
    },
    instanceDefaults: {
      mode: headed ? "headed" : "headless",
      timezone: "Asia/Shanghai",
      noRestore: false,
      blockImages: false,
      blockMedia: false,
      blockAds: false,
      noAnimations: false,
      stealthLevel: "light",
    },
    security: {
      allowEvaluate: true,
      allowDownload: true,
      allowUpload: true,
      allowCookies: false,
      allowScreencast: false,
      allowedDomains: [
        "haiwai.yd126.com",
        "*.yd126.com",
        "app.bigspy.com",
        "*.bigspy.com",
        "www.facebook.com",
        "facebook.com",
        "*.facebook.com",
      ],
      downloadAllowedDomains: [
        "app.bigspy.com",
        "*.bigspy.com",
        "sp2cdn-idea-global.zingfront.com",
        "*.zingfront.com",
        "appcdn-global.zingfront.com",
        "*.dataideaglobal.com",
        "*.fbcdn.net",
        "*.facebook.com",
      ],
      trustedResolveCIDRs: ["127.0.0.1/32", "::1/128"],
      trustedProxyCIDRs: ["127.0.0.1/32", "::1/128"],
      idpi: {
        enabled: false,
        strictMode: false,
        scanContent: false,
        wrapContent: false,
      },
      attach: {
        enabled: false,
        allowHosts: ["127.0.0.1", "localhost", "::1"],
        allowSchemes: ["ws", "wss", "http", "https"],
      },
    },
    multiInstance: {
      strategy: "explicit",
      allocationPolicy: "fcfs",
      instancePortStart: port + 1,
      instancePortEnd: port + 100,
    },
    timeouts: {
      actionSec: 45,
      navigateSec: 90,
      shutdownSec: 10,
    },
  };
}

class PinchTabApi {
  readonly baseUrl: string;
  readonly token: string;
  readonly agentId: string;
  tabId?: string;

  constructor(baseUrl: string, token: string, agentId: string, tabId?: string) {
    this.baseUrl = baseUrl.replace(/\/$/, "");
    this.token = token;
    this.agentId = agentId;
    this.tabId = tabId;
  }

  withTab(tabId?: string): PinchTabApi {
    return new PinchTabApi(this.baseUrl, this.token, this.agentId, tabId || this.tabId);
  }

  private endpoint(
    route: string,
    query?: Record<string, string | number | boolean | undefined>,
  ): string {
    const url = new URL(route, `${this.baseUrl}/`);
    if (this.tabId) url.searchParams.set("tabId", this.tabId);
    for (const [key, value] of Object.entries(query || {})) {
      if (value !== undefined) url.searchParams.set(key, String(value));
    }
    return url.toString();
  }

  async request<T = Record<string, unknown>>(
    route: string,
    options: {
      method?: string;
      body?: unknown;
      query?: Record<string, string | number | boolean | undefined>;
      timeoutMs?: number;
      retries?: number;
    } = {},
  ): Promise<T> {
    const method = options.method || (options.body === undefined ? "GET" : "POST");
    const retries = options.retries ?? 2;
    let lastError: unknown;

    for (let attempt = 0; attempt <= retries; attempt++) {
      try {
        const response = await fetch(this.endpoint(route, options.query), {
          method,
          headers: {
            Authorization: `Bearer ${this.token}`,
            "Content-Type": "application/json",
            "X-Agent-Id": this.agentId,
          },
          body:
            options.body === undefined
              ? undefined
              : JSON.stringify({
                  ...(typeof options.body === "object" && options.body
                    ? (options.body as Record<string, unknown>)
                    : {}),
                  ...(this.tabId &&
                  typeof options.body === "object" &&
                  options.body &&
                  !("tabId" in (options.body as Record<string, unknown>))
                    ? { tabId: this.tabId }
                    : {}),
                }),
          signal: AbortSignal.timeout(options.timeoutMs || 90000),
        });
        const raw = await response.text();
        let data: unknown = raw;
        try {
          data = raw ? JSON.parse(raw) : {};
        } catch {
          // Keep plain text.
        }
        if (!response.ok) {
          const message =
            typeof data === "object" && data
              ? String(
                  (data as Record<string, unknown>).error ||
                    (data as Record<string, unknown>).message ||
                    raw,
                )
              : raw;
          throw new PinchTabHttpError(
            response.status,
            `PinchTab ${method} ${route} 失败 (${response.status})：${message}`,
            data,
          );
        }
        return data as T;
      } catch (error) {
        lastError = error;
        const transientNetworkError =
          error instanceof Error &&
          /could not resolve|timed out|timeout|context deadline|temporarily unavailable/i.test(
            error.message,
          );
        if (error instanceof PinchTabHttpError && error.status < 500 && !transientNetworkError) {
          break;
        }
        if (attempt < retries) await sleep(500 * (attempt + 1));
      }
    }

    throw lastError instanceof Error
      ? lastError
      : new AppError("PINCHTAB_REQUEST", String(lastError));
  }

  async health(): Promise<Record<string, unknown>> {
    return this.request("/health", { timeoutMs: 5000, retries: 0 });
  }

  async navigate(url: string, timeoutSeconds = 90): Promise<void> {
    const current = await this.request<{ url?: string }>("/url", {
      timeoutMs: 5000,
      retries: 0,
    }).catch(() => undefined);
    const comparable = (value: string): string => {
      try {
        const parsed = new URL(value);
        return `${parsed.origin}${parsed.pathname}${parsed.search}`;
      } catch {
        return value;
      }
    };
    if (current?.url && comparable(current.url) === comparable(url)) {
      return;
    }
    const result = await this.request<Record<string, unknown>>("/navigate", {
      body: { url, timeout: timeoutSeconds },
      timeoutMs: (timeoutSeconds + 10) * 1000,
    });
    const tabId = result.tabId || result.id;
    if (typeof tabId === "string") this.tabId = tabId;
  }

  async goBack(): Promise<void> {
    await this.request("/back", {
      body: {},
      timeoutMs: 60000,
    });
  }

  async openTab(url: string): Promise<PinchTabApi> {
    const result = await this.request<Record<string, unknown>>("/tab", {
      body: { action: "new", url },
    });
    let tabId =
      typeof result.tabId === "string"
        ? result.tabId
        : typeof result.id === "string"
          ? result.id
          : undefined;
    if (!tabId) {
      const tabs = await this.request<Array<Record<string, unknown>>>("/tabs");
      const match = tabs.find((item) => item.url === url || item.currentUrl === url);
      if (match && typeof match.id === "string") tabId = match.id;
    }
    if (!tabId) {
      throw new AppError("TAB_CREATE_FAILED", `PinchTab 未返回新标签页 ID：${url}`);
    }
    const tab = new PinchTabApi(this.baseUrl, this.token, this.agentId, tabId);
    await tab.waitForExpression(
      "document.readyState === 'interactive' || document.readyState === 'complete'",
      30000,
      "新标签页加载",
    );
    return tab;
  }

  async close(): Promise<void> {
    if (!this.tabId) return;
    await this.request("/close", {
      body: { tabId: this.tabId },
      retries: 0,
    }).catch(() => undefined);
  }

  async evaluate<T>(expression: string, awaitPromise = true): Promise<T> {
    let lastError: unknown;
    for (let attempt = 0; attempt < 4; attempt++) {
      try {
        const result = await this.request<Record<string, unknown>>("/evaluate", {
          body: { expression, awaitPromise },
          timeoutMs: 45000,
          retries: 1,
        });
        if ("result" in result) return result.result as T;
        if ("value" in result) return result.value as T;
        return result as T;
      } catch (error) {
        lastError = error;
        if (!isTransientPageContextError(error) || attempt >= 3) throw error;
        await sleep(400 * (attempt + 1));
      }
    }
    throw lastError instanceof Error
      ? lastError
      : new AppError("PINCHTAB_EVALUATE", String(lastError));
  }

  async interactiveNodes(): Promise<
    Array<{ ref: string; role: string; name: string; value?: string }>
  > {
    const data = await this.request<{
      nodes?: Array<{ ref: string; role: string; name: string; value?: string }>;
    }>("/snapshot", {
      query: { filter: "interactive", format: "json", maxTokens: 12000 },
      timeoutMs: 30000,
    });
    return data.nodes || [];
  }

  async clickInteractiveName(
    names: string[],
    roles?: string[],
  ): Promise<boolean> {
    const wanted = names.map((item) => item.toLocaleLowerCase());
    const nodes = await this.interactiveNodes();
    for (const node of nodes) {
      if (roles?.length && !roles.includes(node.role)) continue;
      const name = cleanText(node.name).toLocaleLowerCase();
      if (wanted.some((item) => name === item || name.includes(item))) {
        await this.action({ kind: "click", ref: node.ref });
        return true;
      }
    }
    return false;
  }

  async bodyText(): Promise<string> {
    return cleanText(await this.evaluate<string>("document.body?.innerText || ''"));
  }

  async url(): Promise<string> {
    return String(await this.evaluate<string>("location.href"));
  }

  async waitForExpression(
    expression: string,
    timeoutMs = 30000,
    label = "页面条件",
  ): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      try {
        const ok = await this.evaluate<boolean>(
          `(() => { try { return !!(${expression}); } catch { return false; } })()`,
        );
        if (ok) return;
      } catch {
        // Navigation or a transient evaluate failure; retry.
      }
      await sleep(300);
    }
    throw new AppError("WAIT_TIMEOUT", `等待超时：${label}`, await this.url().catch(() => ""));
  }

  async waitForText(text: string, timeoutMs = 30000): Promise<void> {
    await this.waitForExpression(
      `(document.body?.innerText || '').includes(${JSON.stringify(text)})`,
      timeoutMs,
      `页面文字“${text}”`,
    );
  }

  async waitForNetworkIdle(timeoutMs = 20000): Promise<void> {
    await this.request("/wait", {
      body: { load: "networkidle", timeout: timeoutMs },
      timeoutMs: timeoutMs + 5000,
      retries: 0,
    }).catch(() => undefined);
  }

  async action(action: Record<string, unknown>): Promise<Record<string, unknown>> {
    return this.request("/action", { body: action });
  }

  async humanClick(selector: string): Promise<void> {
    try {
      await this.action({ kind: "click", selector, humanize: true });
    } catch (error) {
      if (error instanceof PinchTabHttpError && error.status < 500) {
        await this.action({ kind: "click", selector, mode: "dom" });
      } else {
        throw error;
      }
    }
  }

  async clickAny(selectors: string[], requiredText?: string): Promise<string> {
    for (const selector of selectors) {
      try {
        await this.humanClick(selector);
        if (requiredText) {
          await this.waitForText(requiredText, 12000).catch(() => undefined);
        }
        return selector;
      } catch {
        // Try the next selector.
      }
    }
    throw new AppError(
      "SELECTOR_NOT_FOUND",
      `找不到可点击控件：${selectors.join(" 或 ")}`,
    );
  }

  async clickCenter(
    selector: string,
    stableForMs = 0,
    verifyClickEvent = false,
  ): Promise<boolean> {
    await this.evaluate<boolean>(`(() => {
      const el = document.querySelector(${JSON.stringify(selector)});
      if (!el) return false;
      el.scrollIntoView({ block: 'center', inline: 'center', behavior: 'instant' });
      return true;
    })()`);
    if (stableForMs > 0) {
      const deadline = Date.now() + Math.max(10_000, stableForMs + 5_000);
      let lastKey = "";
      let stableSince = 0;
      while (Date.now() < deadline) {
        const state = await this.evaluate<{
          key: string;
          actionable: boolean;
        } | null>(`(() => {
          const el = document.querySelector(${JSON.stringify(selector)});
          if (!el) return null;
          const rect = el.getBoundingClientRect();
          if (rect.width < 2 || rect.height < 2) return null;
          const x = rect.left + rect.width / 2;
          const y = rect.top + rect.height / 2;
          const hit = document.elementFromPoint(x, y);
          return {
            key: [Math.round(rect.x), Math.round(rect.y), Math.round(rect.width), Math.round(rect.height)].join(':'),
            actionable: !!hit &&
              (el === hit || el.contains(hit)) &&
              !el.disabled &&
              el.getAttribute('aria-disabled') !== 'true',
          };
        })()`).catch(() => null);
        if (!state?.actionable) {
          lastKey = "";
          stableSince = 0;
        } else if (state.key !== lastKey) {
          lastKey = state.key;
          stableSince = Date.now();
        } else if (Date.now() - stableSince >= stableForMs) {
          break;
        }
        await sleep(200);
      }
      if (!lastKey || Date.now() - stableSince < stableForMs) {
        throw new AppError(
          "CLICK_TARGET_NOT_STABLE",
          `点击目标位置或可点击状态未稳定：${selector}`,
        );
      }
    } else {
      await sleep(250);
    }
    const point = await this.evaluate<{ x: number; y: number } | null>(`(() => {
      const el = document.querySelector(${JSON.stringify(selector)});
      if (!el) return null;
      const rect = el.getBoundingClientRect();
      if (rect.width < 2 || rect.height < 2) return null;
      return { x: rect.left + rect.width / 2, y: rect.top + rect.height / 2 };
    })()`);
    if (!point) {
      throw new AppError("CLICK_POINT_NOT_FOUND", `无法定位可点击区域：${selector}`);
    }
    if (verifyClickEvent) {
      await this.evaluate<boolean>(`(() => {
        const el = document.querySelector(${JSON.stringify(selector)});
        if (!el) return false;
        window.__pinchtabClickProbe?.abort?.();
        const controller = new AbortController();
        const events = [];
        for (const type of ['pointerdown', 'mousedown', 'pointerup', 'mouseup', 'click']) {
          el.addEventListener(type, (event) => {
            events.push({ type: event.type, target: event.target === el });
          }, { capture: true, signal: controller.signal });
        }
        window.__pinchtabClickProbe = {
          events,
          abort: () => controller.abort(),
        };
        return true;
      })()`);
    }
    await this.action({ kind: "mouse-move", x: point.x, y: point.y });
    await sleep(80 + randomInt(0, 120));
    await this.action({ kind: "mouse-down", button: "left" });
    await sleep(60 + randomInt(0, 90));
    await this.action({ kind: "mouse-up", button: "left" });
    if (!verifyClickEvent) return true;
    await sleep(150);
    const eventState = await this.evaluate<{
      events: Array<{ type: string; target: boolean }>;
    }>(`(() => {
      const probe = window.__pinchtabClickProbe;
      const events = Array.isArray(probe?.events) ? [...probe.events] : [];
      probe?.abort?.();
      delete window.__pinchtabClickProbe;
      return { events };
    })()`).catch(() => ({ events: [] }));
    if (!eventState.events.some((event) => event.type === "click")) {
      throw new AppError(
        "CLICK_EVENT_NOT_RECEIVED",
        `鼠标事件已发送，但目标按钮未收到 click：${selector}`,
        eventState.events,
      );
    }
    return true;
  }

  async evaluateViaCdp<T>(expression: string): Promise<T> {
    const target = await this.findCdpTargetForCurrentTab();
    const socket = new WebSocket(String(target.webSocketDebuggerUrl));
    await new Promise<void>((resolve, reject) => {
      socket.addEventListener("open", () => resolve(), { once: true });
      socket.addEventListener("error", () => reject(new Error("CDP WebSocket 连接失败")), {
        once: true,
      });
    });
    const pending = new Map<
      number,
      { resolve: (value: Record<string, unknown>) => void; reject: (error: Error) => void }
    >();
    let commandId = 0;
    socket.addEventListener("message", (event) => {
      const message = JSON.parse(String(event.data)) as {
        id?: number;
        result?: Record<string, unknown>;
        error?: { message?: string };
      };
      if (!message.id) return;
      const entry = pending.get(message.id);
      if (!entry) return;
      pending.delete(message.id);
      if (message.error) entry.reject(new Error(message.error.message || "CDP 命令失败"));
      else entry.resolve(message.result || {});
    });
    const send = (method: string, params: Record<string, unknown>) =>
      new Promise<Record<string, unknown>>((resolve, reject) => {
        const id = ++commandId;
        pending.set(id, { resolve, reject });
        socket.send(JSON.stringify({ id, method, params }));
      });
    try {
      const result = await send("Runtime.evaluate", {
        expression,
        returnByValue: true,
        awaitPromise: true,
      });
      const remoteObject = result.result as { value?: T } | undefined;
      return remoteObject?.value as T;
    } finally {
      socket.close();
      for (const entry of pending.values()) {
        entry.reject(new Error("CDP 连接已关闭"));
      }
      pending.clear();
    }
  }

  async dispatchPointerClick(selector: string): Promise<void> {
    const dispatched = await this.evaluate<boolean>(`(() => {
      const el = document.querySelector(${JSON.stringify(selector)});
      if (!el) return false;
      el.scrollIntoView({ block: 'center', inline: 'center', behavior: 'instant' });
      const rect = el.getBoundingClientRect();
      const options = {
        bubbles: true,
        cancelable: true,
        composed: true,
        view: window,
        clientX: rect.left + rect.width / 2,
        clientY: rect.top + rect.height / 2,
        button: 0,
        buttons: 1,
      };
      el.dispatchEvent(new PointerEvent('pointerover', options));
      el.dispatchEvent(new PointerEvent('pointerenter', options));
      el.dispatchEvent(new PointerEvent('pointerdown', { ...options, pointerId: 1, isPrimary: true, pointerType: 'mouse' }));
      el.dispatchEvent(new MouseEvent('mousedown', options));
      el.dispatchEvent(new PointerEvent('pointerup', { ...options, buttons: 0, pointerId: 1, isPrimary: true, pointerType: 'mouse' }));
      el.dispatchEvent(new MouseEvent('mouseup', { ...options, buttons: 0 }));
      el.dispatchEvent(new MouseEvent('click', options));
      if (typeof el.click === 'function') el.click();
      return true;
    })()`);
    if (!dispatched) {
      throw new AppError("POINTER_CLICK_FAILED", `无法向元素派发点击事件：${selector}`);
    }
  }

  async typeHuman(
    selector: string,
    value: string,
    options: CliOptions,
    clear = true,
  ): Promise<void> {
    await this.action({ kind: "focus", selector });
    if (clear) await this.action({ kind: "press", key: "ctrl+a" });

    let offset = 0;
    while (offset < value.length) {
      const width = 2 + randomInt(0, 5);
      const chunk = value.slice(offset, offset + width);
      await this.action({ kind: "type", selector, text: chunk });
      offset += width;
      await sleep(25 + randomInt(0, 85));
    }
  }

  async typeFocused(value: string, selector: string, clear = true): Promise<void> {
    if (clear) await this.action({ kind: "press", key: "ctrl+a" });
    let offset = 0;
    while (offset < value.length) {
      const width = 2 + randomInt(0, 5);
      await this.action({
        kind: "keyboard-type",
        text: value.slice(offset, offset + width),
      });
      offset += width;
      await sleep(25 + randomInt(0, 80));
    }
  }

  async fill(selector: string, value: string): Promise<void> {
    await this.action({ kind: "fill", selector, text: value });
  }

  async setInputValue(selector: string, value: string, label = "输入框"): Promise<void> {
    const actual = await this.evaluate<string>(`(() => {
      const el = document.querySelector(${JSON.stringify(selector)});
      if (!(el instanceof HTMLInputElement || el instanceof HTMLTextAreaElement)) {
        throw new Error('target is not a text input');
      }
      const prototype = el instanceof HTMLInputElement ? HTMLInputElement.prototype : HTMLTextAreaElement.prototype;
      const setter = Object.getOwnPropertyDescriptor(prototype, 'value')?.set;
      if (!setter) throw new Error('native value setter unavailable');
      el.focus();
      setter.call(el, ${JSON.stringify(value)});
      el.dispatchEvent(new InputEvent('input', { bubbles: true, inputType: 'insertText', data: ${JSON.stringify(value)} }));
      el.dispatchEvent(new Event('change', { bubbles: true }));
      return String(el.value || '');
    })()`);
    if (actual !== value) {
      throw new AppError("INPUT_VALUE_NOT_SET", `${label}赋值后内容不一致`);
    }
  }

  async fillVerified(selector: string, value: string, label: string): Promise<void> {
    const matches = () =>
      this.evaluate<boolean>(`(() => {
        const el = document.querySelector(${JSON.stringify(selector)});
        return !!el && String(el.value || '') === ${JSON.stringify(value)};
      })()`);

    await this.focusControl(selector).catch(() => undefined);
    await this.action({ kind: "press", key: "ctrl+a" }).catch(() => undefined);
    let offset = 0;
    while (offset < value.length) {
      const width = 2 + randomInt(0, 5);
      await this.action({
        kind: "type",
        selector,
        text: value.slice(offset, offset + width),
      });
      offset += width;
      await sleep(25 + randomInt(0, 85));
    }
    if (await matches().catch(() => false)) return;

    await this.fill(selector, value).catch(() => undefined);
    if (await matches().catch(() => false)) return;

    await this.setInputValue(selector, value, label);
    if (!(await matches().catch(() => false))) {
      throw new AppError("INPUT_VALUE_NOT_SET", `${label}无法写入`);
    }
  }

  async focusControl(selector: string): Promise<void> {
    const isFocused = () =>
      this.evaluate<boolean>(`(() => {
        const el = document.querySelector(${JSON.stringify(selector)});
        return !!el && document.activeElement === el;
      })()`);

    for (const action of [
      { kind: "click", selector, humanize: true },
      { kind: "click", selector, mode: "dom" },
      { kind: "click", selector, mode: "dispatch" },
      { kind: "focus", selector },
    ] as Array<Record<string, unknown>>) {
      await this.action(action).catch(() => undefined);
      if (await isFocused().catch(() => false)) return;
      await sleep(250);
    }

    await this.clickCenter(selector).catch(() => undefined);
    const focusedAfterPointer = await this.evaluate<boolean>(`(() => {
      const el = document.querySelector(${JSON.stringify(selector)});
      if (!el) return false;
      if (document.activeElement === el) return true;
      if (typeof el.focus === 'function') el.focus();
      return document.activeElement === el;
    })()`).catch(() => false);
    if (focusedAfterPointer) return;

    const metadata = await this.evaluate<Record<string, unknown>>(`(() => {
      const el = document.querySelector(${JSON.stringify(selector)});
      if (!el) return { found: false };
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      const hit = document.elementFromPoint(rect.left + rect.width / 2, rect.top + rect.height / 2);
      const parents = [];
      let cursor = el.parentElement;
      for (let i = 0; i < 5 && cursor; i++, cursor = cursor.parentElement) {
        const parentStyle = getComputedStyle(cursor);
        const parentRect = cursor.getBoundingClientRect();
        parents.push({
          tag: cursor.tagName,
          cls: String(cursor.className || '').slice(0, 160),
          pointerEvents: parentStyle.pointerEvents,
          display: parentStyle.display,
          rect: {
            x: parentRect.x,
            y: parentRect.y,
            width: parentRect.width,
            height: parentRect.height,
          },
        });
      }
      return {
        found: true,
        tag: el.tagName,
        type: el.getAttribute('type'),
        disabled: !!el.disabled,
        readOnly: !!el.readOnly,
        tabIndex: el.tabIndex,
        display: style.display,
        visibility: style.visibility,
        opacity: style.opacity,
        pointerEvents: style.pointerEvents,
        rect: { x: rect.x, y: rect.y, width: rect.width, height: rect.height },
        hit: hit ? { tag: hit.tagName, cls: String(hit.className || '').slice(0, 160) } : null,
        parents,
      };
    })()`);
    throw new AppError(
      "CONTROL_FOCUS_FAILED",
      "页面控件无法获得焦点，可能被弹窗或加载遮罩挡住",
      metadata,
    );
  }

  async check(selector: string): Promise<void> {
    const checked = await this.evaluate<boolean>(
      `(() => { const el = document.querySelector(${JSON.stringify(selector)}); return !!el?.checked; })()`,
    );
    if (!checked) {
      try {
        await this.action({ kind: "check", selector });
      } catch {
        await this.action({ kind: "click", selector, mode: "dom" });
      }
    }
  }

  async scrollHuman(options: CliOptions, pixels = 500): Promise<void> {
    await this.action({
      kind: "mouse-wheel",
      x: 600 + randomInt(-80, 80),
      y: 420 + randomInt(-60, 60),
      deltaY: pixels + randomInt(-100, 180),
    });
    await jitter(options, 0.5);
  }

  async upload(
    selector: string,
    filePath: string,
    encoding: "path" | "base64" = "path",
  ): Promise<void> {
    const fileName = path.basename(filePath);
    if (encoding === "base64") {
      const mimeByExtension: Record<string, string> = {
        ".jpg": "image/jpeg",
        ".jpeg": "image/jpeg",
        ".png": "image/png",
        ".webp": "image/webp",
      };
      const mime = mimeByExtension[path.extname(fileName).toLowerCase()] || "application/octet-stream";
      const content = await readFile(filePath);
      await this.request("/upload", {
        body: {
          selector,
          files: [`data:${mime};base64,${content.toString("base64")}`],
          fileNames: [fileName],
        },
        timeoutMs: 120000,
      });
      return;
    }
    const profileRoot = path.join(RUNTIME_DIR, "profiles");
    const profileStateUploadDirs = (await readdir(profileRoot, { withFileTypes: true }).catch(() => []))
      .filter((entry) => entry.isDirectory())
      .map((entry) =>
        path.join(profileRoot, entry.name, ".pinchtab-state", "uploads"),
      );
    const uploadDirs = [
      path.join(RUNTIME_DIR, "state", "uploads"),
      ...profileStateUploadDirs,
      process.env.APPDATA
        ? path.join(process.env.APPDATA, "pinchtab", "state", "uploads")
        : "",
    ].filter(Boolean);
    const sourceInfo = await stat(filePath);
    const sourceExtension = path.extname(fileName);
    const sourceHash = createHash("sha1")
      .update(`${path.resolve(filePath)}|${sourceInfo.size}|${sourceInfo.mtimeMs}`)
      .digest("hex")
      .slice(0, 10);
    const stagedName = `staged-upload-${sourceHash}${sourceExtension}`;
    for (const uploadDir of uploadDirs) {
      await mkdir(uploadDir, { recursive: true });
      const stagedPath = path.join(uploadDir, stagedName);
      if (!(await fileExists(stagedPath))) {
        await link(filePath, stagedPath).catch(async () => {
          await copyFile(filePath, stagedPath).catch(() => undefined);
        });
      }
    }
    try {
      await this.request("/upload", {
        body: {
          selector,
          paths: [stagedName],
          fileNames: [fileName],
        },
        timeoutMs: 120000,
      });
    } catch (error) {
      const extension = path.extname(fileName).toLowerCase();
      if ([".mp4", ".mov", ".webm"].includes(extension)) {
        throw error;
      }
      warn(`视频路径上传失败，改用 base64：${(error as Error).message}`);
      const mimeByExtension: Record<string, string> = {
        ".mp4": "video/mp4",
        ".mov": "video/quicktime",
        ".webm": "video/webm",
      };
      const mime = mimeByExtension[path.extname(fileName).toLowerCase()] || "application/octet-stream";
      const content = await readFile(filePath);
      await this.request("/upload", {
        body: {
          selector,
          files: [`data:${mime};base64,${content.toString("base64")}`],
          fileNames: [fileName],
        },
        timeoutMs: 180000,
      });
    }
  }

  async setFileInputFilesViaCdp(
    selector: string,
    filePaths: string | string[],
  ): Promise<void> {
    const files = Array.isArray(filePaths) ? filePaths : [filePaths];
    if (!files.length) {
      throw new AppError("CDP_FILE_INPUT_EMPTY", "没有可上传到文件输入的文件");
    }
    const target = await this.findCdpTargetForCurrentTab();

    const socket = new WebSocket(String(target.webSocketDebuggerUrl));
    const pending = new Map<
      number,
      { resolve: (value: unknown) => void; reject: (error: Error) => void }
    >();
    let commandId = 0;
    const send = (method: string, params: Record<string, unknown> = {}) =>
      new Promise<Record<string, unknown>>((resolve, reject) => {
        const id = ++commandId;
        pending.set(id, {
          resolve: (value) => resolve(value as Record<string, unknown>),
          reject,
        });
        socket.send(JSON.stringify({ id, method, params }));
      });

    await new Promise<void>((resolve, reject) => {
      socket.addEventListener("open", () => resolve(), { once: true });
      socket.addEventListener("error", () => reject(new Error("CDP WebSocket 连接失败")), {
        once: true,
      });
    });
    socket.addEventListener("message", (event) => {
      const message = JSON.parse(String(event.data)) as {
        id?: number;
        result?: Record<string, unknown>;
        error?: { message?: string };
      };
      if (!message.id) return;
      const entry = pending.get(message.id);
      if (!entry) return;
      pending.delete(message.id);
      if (message.error) entry.reject(new Error(message.error.message || "CDP 命令失败"));
      else entry.resolve(message.result || {});
    });

    try {
      await send("Runtime.enable");
      const evaluated = await send("Runtime.evaluate", {
        expression: `document.querySelector(${JSON.stringify(selector)})`,
        returnByValue: false,
        objectGroup: "facebook-upload",
      });
      const result = evaluated.result as { objectId?: string } | undefined;
      if (!result?.objectId) {
        throw new AppError("CDP_FILE_INPUT_NOT_FOUND", `CDP 找不到文件输入：${selector}`);
      }
      await send("DOM.setFileInputFiles", {
        files,
        objectId: result.objectId,
      });
      await send("Runtime.releaseObjectGroup", { objectGroup: "facebook-upload" });
    } finally {
      socket.close();
      for (const entry of pending.values()) {
        entry.reject(new Error("CDP 连接已关闭"));
      }
      pending.clear();
    }
    log(
      `Chrome CDP 已设置上传文件：${files
        .map((filePath) => path.basename(filePath))
        .join(" / ")}`,
    );
  }

  async setFileInputFilesViaCdpDom(
    filePaths: string | string[],
  ): Promise<boolean> {
    const files = Array.isArray(filePaths) ? filePaths : [filePaths];
    if (!files.length) return false;
    const target = await this.findCdpTargetForCurrentTab();
    const socket = new WebSocket(String(target.webSocketDebuggerUrl));
    await new Promise<void>((resolve, reject) => {
      socket.addEventListener("open", () => resolve(), { once: true });
      socket.addEventListener("error", () => reject(new Error("CDP WebSocket 连接失败")), {
        once: true,
      });
    });
    const pending = new Map<
      number,
      { resolve: (value: Record<string, unknown>) => void; reject: (error: Error) => void }
    >();
    let commandId = 0;
    socket.addEventListener("message", (event) => {
      const message = JSON.parse(String(event.data)) as {
        id?: number;
        result?: Record<string, unknown>;
        error?: { message?: string };
      };
      if (!message.id) return;
      const entry = pending.get(message.id);
      if (!entry) return;
      pending.delete(message.id);
      if (message.error) entry.reject(new Error(message.error.message || "CDP 命令失败"));
      else entry.resolve(message.result || {});
    });
    const send = (method: string, params: Record<string, unknown> = {}) =>
      new Promise<Record<string, unknown>>((resolve, reject) => {
        const id = ++commandId;
        pending.set(id, { resolve, reject });
        socket.send(JSON.stringify({ id, method, params }));
      });
    try {
      await send("DOM.enable");
      const acceptFor = (node: Record<string, unknown>) => {
        const attributes = Array.isArray(node.attributes)
          ? (node.attributes as string[])
          : [];
        for (let index = 0; index < attributes.length; index += 2) {
          if (attributes[index] === "accept") return String(attributes[index + 1] || "");
        }
        return "";
      };
      const deadline = Date.now() + 5_000;
      while (Date.now() < deadline) {
        const documentResult = await send("DOM.getFlattenedDocument", {
          depth: -1,
          pierce: true,
        });
        const nodes = Array.isArray(documentResult.nodes)
          ? (documentResult.nodes as Array<Record<string, unknown>>)
          : [];
        const fileInputs = nodes.filter((node) => {
          if (String(node.nodeName || "") !== "INPUT") return false;
          const attributes = Array.isArray(node.attributes)
            ? (node.attributes as string[])
            : [];
          for (let index = 0; index < attributes.length; index += 2) {
            if (
              attributes[index] === "type" &&
              String(attributes[index + 1] || "").toLocaleLowerCase() === "file"
            ) {
              return true;
            }
          }
          return false;
        });
        const videoInputs = fileInputs.filter((node) =>
          /video|mp4|quicktime|webm/i.test(acceptFor(node)),
        );
        const input = videoInputs[videoInputs.length - 1] || fileInputs[fileInputs.length - 1];
        const backendNodeId = Number(input?.backendNodeId || 0);
        if (backendNodeId) {
          await send("DOM.setFileInputFiles", { files, backendNodeId });
          debug(`通过 CDP DOM 设置隐藏文件输入：${path.basename(files[0])}`);
          return true;
        }
        await sleep(500);
      }
      return false;
    } finally {
      socket.close();
      for (const entry of pending.values()) {
        entry.reject(new Error("CDP 连接已关闭"));
      }
      pending.clear();
    }
  }

  private async findCdpTargetForCurrentTab(): Promise<Record<string, unknown>> {
    const currentTab = this.tabId
      ? { tabId: this.tabId }
      : await this.request<{ tabId?: string }>("/url", {
          timeoutMs: 5_000,
          retries: 0,
        }).catch(() => ({}));
    const currentUrl = await this.url().catch(() => "");
    const instancePort = Number(new URL(this.baseUrl).port);
    const likelyPorts = Array.from({ length: 8 }, (_, index) => instancePort + index);
    const remainingPorts = Array.from({ length: 100 }, (_, index) => 9878 + index)
      .filter((port) => !likelyPorts.includes(port));
    const findInTargets = (targets: Array<Record<string, unknown>>) => {
      const exact = currentTab.tabId
        ? targets.find((item) => item.id === currentTab.tabId)
        : undefined;
      const matchingUrl = currentUrl
        ? targets.find(
            (item) => item.type === "page" && item.url === currentUrl,
          )
        : undefined;
      const businessPage = targets.find(
        (item) =>
          item.type === "page" &&
          /business\.facebook\.com/i.test(String(item.url || "")),
      );
      const facebookPage = targets.find(
        (item) =>
          item.type === "page" &&
          /facebook\.com/i.test(String(item.url || "")),
      );
      return exact || matchingUrl || businessPage || facebookPage;
    };
    const readTargets = async (port: number) => {
      try {
        const response = await fetch(`http://127.0.0.1:${port}/json/list`, {
          signal: AbortSignal.timeout(1_500),
        });
        if (!response.ok) return [];
        return (await response.json()) as Array<Record<string, unknown>>;
      } catch {
        return [] as Array<Record<string, unknown>>;
      }
    };

    for (const port of likelyPorts) {
      const target = findInTargets(await readTargets(port));
      if (target?.webSocketDebuggerUrl) {
        debug(`使用 Chrome CDP 端口：${port}`);
        return target;
      }
    }
    for (let start = 0; start < remainingPorts.length; start += 16) {
      const ports = remainingPorts.slice(start, start + 16);
      const results = await Promise.all(ports.map(readTargets));
      const target = findInTargets(results.flat());
      if (target?.webSocketDebuggerUrl) {
        debug(
          `使用 Chrome CDP 端口：${ports.find((port) => {
            return results[ports.indexOf(port)]?.some(
              (item) => item.webSocketDebuggerUrl === target.webSocketDebuggerUrl,
            );
          })}`,
        );
        return target;
      }
    }
    throw new AppError(
      "CDP_TARGET_NOT_FOUND",
      `找不到当前标签页的 Chrome CDP 目标：${currentUrl || "unknown"}`,
    );
  }

  async setFileInputFilesViaNativeChooser(
    buttonSelector: string,
    filePaths: string | string[],
  ): Promise<void> {
    const files = Array.isArray(filePaths) ? filePaths : [filePaths];
    if (files.length !== 1) {
      throw new AppError(
        "CDP_NATIVE_CHOOSER_SINGLE_FILE_ONLY",
        "原生文件选择器当前只支持一次选择一个视频",
      );
    }
    const target = await this.findCdpTargetForCurrentTab();
    const socket = new WebSocket(String(target.webSocketDebuggerUrl));
    await new Promise<void>((resolve, reject) => {
      socket.addEventListener("open", () => resolve(), { once: true });
      socket.addEventListener("error", () => reject(new Error("CDP WebSocket 连接失败")), {
        once: true,
      });
    });

    const pending = new Map<
      number,
      { resolve: (value: Record<string, unknown>) => void; reject: (error: Error) => void }
    >();
    let commandId = 0;
    let resolveChooser: ((value: Record<string, unknown>) => void) | undefined;
    const chooserOpened = new Promise<Record<string, unknown>>((resolve) => {
      resolveChooser = resolve;
    });
    socket.addEventListener("message", (event) => {
      const message = JSON.parse(String(event.data)) as {
        id?: number;
        method?: string;
        params?: Record<string, unknown>;
        result?: Record<string, unknown>;
        error?: { message?: string };
      };
      if (!message.id) {
        if (message.method === "Page.fileChooserOpened") {
          resolveChooser?.(message.params || {});
        }
        return;
      }
      const entry = pending.get(message.id);
      if (!entry) return;
      pending.delete(message.id);
      if (message.error) entry.reject(new Error(message.error.message || "CDP 命令失败"));
      else entry.resolve(message.result || {});
    });
    const send = (method: string, params: Record<string, unknown> = {}) =>
      new Promise<Record<string, unknown>>((resolve, reject) => {
        const id = ++commandId;
        pending.set(id, { resolve, reject });
        socket.send(JSON.stringify({ id, method, params }));
      });

    try {
      await send("Page.enable");
      await send("Page.bringToFront");
      await send("DOM.enable");
      await send("Page.setInterceptFileChooserDialog", { enabled: true });
      const pointResult = await send("Runtime.evaluate", {
        expression: `(() => {
          const button = document.querySelector(${JSON.stringify(buttonSelector)});
          if (!button) return null;
          button.scrollIntoView({ block: 'center', inline: 'center', behavior: 'instant' });
          let rect = button.getBoundingClientRect();
          const desiredTop = Math.min(620, innerHeight - 120);
          const delta = rect.top - desiredTop;
          if (Math.abs(delta) > 20) {
            let scroller = button.parentElement;
            while (scroller && scroller !== document.body) {
              if (scroller.scrollHeight > scroller.clientHeight + 20) {
                scroller.scrollTop += delta;
                break;
              }
              scroller = scroller.parentElement;
            }
            if (!scroller || scroller === document.body) {
              window.scrollBy({ top: delta, behavior: 'instant' });
            }
            rect = button.getBoundingClientRect();
          }
          return { x: rect.left + rect.width / 2, y: rect.top + rect.height / 2 };
        })()`,
        returnByValue: true,
      });
      const point = (pointResult.result as { value?: { x?: number; y?: number } } | undefined)
        ?.value;
      if (typeof point?.x !== "number" || typeof point?.y !== "number") {
        throw new AppError("CDP_NATIVE_CHOOSER_BUTTON_NOT_FOUND", "找不到 Add Video 按钮");
      }
      for (const event of [
        { type: "mouseMoved", x: point.x, y: point.y },
        { type: "mousePressed", x: point.x, y: point.y, button: "left", clickCount: 1 },
        { type: "mouseReleased", x: point.x, y: point.y, button: "left", clickCount: 1 },
      ]) {
        await send("Input.dispatchMouseEvent", event);
      }
      let chooser: Record<string, unknown> | undefined;
      try {
        chooser = await Promise.race([
          chooserOpened,
          new Promise<Record<string, unknown>>((_, reject) =>
            setTimeout(() => reject(new Error("mouse chooser timeout")), 5_000),
          ),
        ]);
      } catch {
        await send("Runtime.evaluate", {
          expression: `(() => {
            const button = document.querySelector(${JSON.stringify(buttonSelector)});
            if (!button) return false;
            button.focus();
            return true;
          })()`,
          returnByValue: true,
        });
        for (const type of ["keyDown", "keyUp"]) {
          await send("Input.dispatchKeyEvent", {
            type,
            key: "Enter",
            code: "Enter",
            windowsVirtualKeyCode: 13,
            nativeVirtualKeyCode: 13,
          });
        }
        try {
          chooser = await Promise.race([
            chooserOpened,
            new Promise<Record<string, unknown>>((_, reject) =>
              setTimeout(() => reject(new Error("keyboard chooser timeout")), 10_000),
            ),
          ]);
        } catch {
          await send("Runtime.evaluate", {
            expression: `(() => {
              const button = document.querySelector(${JSON.stringify(buttonSelector)});
              if (!button) return false;
              button.focus();
              return true;
            })()`,
            returnByValue: true,
          });
          const inputResult = await send("Runtime.evaluate", {
            expression: `[...document.querySelectorAll('input[type="file"]')]
              .find((el) => /video/i.test(el.getAttribute('accept') || '')) ||
              document.querySelector('input[type="file"]')`,
            returnByValue: false,
          });
          const resultObject = inputResult.result as { objectId?: string } | undefined;
          if (resultObject?.objectId) {
            await send("DOM.setFileInputFiles", {
              files,
              objectId: resultObject.objectId,
            });
          } else {
            for (const type of ["keyDown", "keyUp"]) {
              await send("Input.dispatchKeyEvent", {
                type,
                key: "Escape",
                code: "Escape",
                windowsVirtualKeyCode: 27,
                nativeVirtualKeyCode: 27,
              }).catch(() => undefined);
            }
            throw new AppError(
              "CDP_FILE_CHOOSER_NOT_OPENED",
              `Add Video 未打开文件选择器，也未暴露文件输入框：${path.basename(files[0])}`,
            );
          }
        }
      }
      if (chooser) {
        const backendNodeId = Number(chooser.backendNodeId || 0);
        if (!backendNodeId) {
          throw new AppError("CDP_NATIVE_CHOOSER_NODE_MISSING", "文件选择器未返回节点");
        }
        await send("DOM.setFileInputFiles", { files, backendNodeId });
      }
      await send("Page.setInterceptFileChooserDialog", { enabled: false });
      debug(`跨主页 Reel 已选择视频：${path.basename(files[0])}`);
    } finally {
      await send("Page.setInterceptFileChooserDialog", { enabled: false }).catch(
        () => undefined,
      );
      socket.close();
      for (const entry of pending.values()) {
        entry.reject(new Error("CDP 连接已关闭"));
      }
      pending.clear();
    }
  }

  async insertTextViaCdp(text: string): Promise<void> {
    const target = await this.findCdpTargetForCurrentTab();
    const socket = new WebSocket(String(target.webSocketDebuggerUrl));
    await new Promise<void>((resolve, reject) => {
      socket.addEventListener("open", () => resolve(), { once: true });
      socket.addEventListener("error", () => reject(new Error("CDP WebSocket 连接失败")), {
        once: true,
      });
    });
    const pending = new Map<
      number,
      { resolve: (value: Record<string, unknown>) => void; reject: (error: Error) => void }
    >();
    let commandId = 0;
    socket.addEventListener("message", (event) => {
      const message = JSON.parse(String(event.data)) as {
        id?: number;
        result?: Record<string, unknown>;
        error?: { message?: string };
      };
      if (!message.id) return;
      const entry = pending.get(message.id);
      if (!entry) return;
      pending.delete(message.id);
      if (message.error) entry.reject(new Error(message.error.message || "CDP 命令失败"));
      else entry.resolve(message.result || {});
    });
    const send = (method: string, params: Record<string, unknown> = {}) =>
      new Promise<Record<string, unknown>>((resolve, reject) => {
        const id = ++commandId;
        pending.set(id, { resolve, reject });
        socket.send(JSON.stringify({ id, method, params }));
      });
    try {
      await send("Input.insertText", { text });
    } finally {
      socket.close();
      for (const entry of pending.values()) {
        entry.reject(new Error("CDP 连接已关闭"));
      }
      pending.clear();
    }
  }

  async download(url: string, filePath: string): Promise<void> {
    await mkdir(path.dirname(filePath), { recursive: true });
    const temporary = `${filePath}.part`;
    const metadataPath = `${filePath}.part.json`;
    try {
      let offset = 0;
      try {
        const metadata = await readJson<{ url?: string }>(metadataPath);
        if (metadata.url !== url) {
          await unlink(temporary).catch(() => undefined);
          offset = 0;
        } else {
          offset = (await stat(temporary)).size;
        }
        debug(`发现临时视频文件，从 ${(offset / 1024 / 1024).toFixed(1)} MB 处续传`);
      } catch {
        offset = 0;
        if (await fileExists(temporary)) {
          await unlink(temporary).catch(() => undefined);
        }
      }
      await writeJsonAtomic(metadataPath, { url });

      for (let attempt = 0; attempt < 12; attempt++) {
        const response = await fetch(url, {
          headers: {
            Accept: "video/mp4,video/*;q=0.9,*/*;q=0.5",
            "User-Agent":
              "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/158.0.0.0 Safari/537.36",
            ...(offset > 0 ? { Range: `bytes=${offset}-` } : {}),
          },
          signal: AbortSignal.timeout(120000),
        });
        if (response.status === 416 && offset > 0) break;
        if (!response.ok || !response.body) {
          throw new Error(`CDN responded ${response.status}`);
        }

        const append = offset > 0 && response.status === 206;
        if (offset > 0 && !append) offset = 0;
        const expected = Number(response.headers.get("content-length") || 0);
        let transferred = 0;
        const counter = new Transform({
          transform(chunk, _encoding, callback) {
            transferred += chunk.length;
            callback(null, chunk);
          },
        });
        try {
          await pipeline(
            Readable.fromWeb(response.body as Parameters<typeof Readable.fromWeb>[0]),
            counter,
            createWriteStream(temporary, { flags: append ? "a" : "w" }),
          );
        } catch (streamError) {
          const currentSize = (await stat(temporary).catch(() => ({ size: offset }))).size;
          if (currentSize <= offset) throw streamError;
        }

        const currentSize = (await stat(temporary)).size;
        offset = currentSize;
        if (expected === 0 || transferred >= expected) {
          log(`视频下载完成：${(currentSize / 1024 / 1024).toFixed(1)} MB`);
          break;
        }
        log(
          `视频分片下载 ${attempt + 1}/12：${(currentSize / 1024 / 1024).toFixed(1)} MB`,
        );
      }
      if (offset === 0) {
        throw new Error("下载后文件为空");
      }
      await rename(temporary, filePath);
      await unlink(metadataPath).catch(() => undefined);
    } catch (directError) {
      warn(`CDN 直连下载失败，改用 PinchTab 浏览器会话：${(directError as Error).message}`);
      await this.request("/download", {
        query: {
          url,
          output: "file",
          path: filePath,
        },
        timeoutMs: 45000,
      });
    }
    if (!(await fileExists(filePath))) {
      throw new AppError("DOWNLOAD_FAILED", `PinchTab 未生成下载文件：${filePath}`);
    }
  }
}

class PinchTabRuntime {
  readonly options: CliOptions;
  readonly token: string;
  manager?: PinchTabApi;
  process?: ChildProcess;
  startedByScript = false;
  readonly logPath = path.join(LOG_DIR, "pinchtab.log");

  constructor(options: CliOptions) {
    this.options = options;
    this.token = createHash("sha256")
      .update(`${SCRIPT_DIR}|${process.env.USERNAME || process.env.USER || "user"}|pinchtab`)
      .digest("hex");
  }

  async start(): Promise<PinchTabApi> {
    await mkdir(RUNTIME_DIR, { recursive: true });
    await mkdir(LOG_DIR, { recursive: true });
    await mkdir(VIDEOS_DIR, { recursive: true });

    const baseUrl = `http://127.0.0.1:${this.options.port}`;
    let manager = new PinchTabApi(baseUrl, this.token, "facebook-publisher");
    if (await this.isHealthy(manager)) {
      this.manager = manager;
      debug(`复用已运行的 PinchTab 管理服务：${baseUrl}`);
      return manager;
    }
    if (this.options.externalPinchTab) {
      throw new AppError(
        "PINCHTAB_NOT_RUNNING",
        `PinchTab 管理服务未运行：${baseUrl}。请先执行 npm run start`,
      );
    }

    const chromeBinary = discoverChromeBinary();
    const runtimeConfig = renderRuntimeConfig(
      this.options.port,
      this.token,
      this.options.headed,
      chromeBinary,
    );
    await writeJsonAtomic(RUNTIME_CONFIG_PATH, runtimeConfig);

    const binary = await resolvePinchTabBinary();
    const logStream = createWriteStream(this.logPath, { flags: "a" });
    logStream.write(
      `\n=== PinchTab started ${new Date().toISOString()} on port ${this.options.port} ===\n`,
    );
    this.process = spawn(binary, ["server"], {
      cwd: SCRIPT_DIR,
      windowsHide: true,
      env: {
        ...process.env,
        PINCHTAB_CONFIG: RUNTIME_CONFIG_PATH,
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    this.process.stdout?.pipe(logStream);
    this.process.stderr?.pipe(logStream);
    this.process.once("exit", () => {
      logStream.end();
    });
    this.startedByScript = true;

    const deadline = Date.now() + 45000;
    while (Date.now() < deadline) {
      if (await this.isHealthy(manager)) {
        this.manager = manager;
        return manager;
      }
      if (this.process.exitCode !== null) break;
      await sleep(500);
    }

    throw new AppError(
      "PINCHTAB_START_FAILED",
      `PinchTab 未能在端口 ${this.options.port} 启动。日志：${this.logPath}`,
    );
  }

  private async isHealthy(api: PinchTabApi): Promise<boolean> {
    try {
      const body = await api.health();
      return body.status === "ok";
    } catch {
      return false;
    }
  }

  async stop(): Promise<void> {
    if (!this.startedByScript || !this.process || this.process.exitCode !== null) return;
    this.process.kill("SIGTERM");
    await Promise.race([
      new Promise<void>((resolve) => this.process?.once("exit", () => resolve())),
      sleep(12000),
    ]);
    if (this.process.exitCode === null) this.process.kill("SIGKILL");
  }
}

class ProfileManager {
  readonly manager: PinchTabApi;
  readonly token: string;
  readonly options: CliOptions;
  private activeProfileId?: string;
  private readonly profileApis = new Map<string, PinchTabApi>();
  private readonly authenticatedProfiles = new Set<string>();

  constructor(manager: PinchTabApi, token: string, options: CliOptions) {
    this.manager = manager;
    this.token = token;
    this.options = options;
  }

  private async readInstanceRegistry(): Promise<ProfileInstanceRegistry> {
    if (!(await fileExists(PROFILE_INSTANCES_PATH))) return { instances: {} };
    const parsed = await readJson<Partial<ProfileInstanceRegistry>>(PROFILE_INSTANCES_PATH)
      .catch(() => ({}));
    return {
      instances:
        parsed.instances && typeof parsed.instances === "object"
          ? parsed.instances
          : {},
    };
  }

  private async saveInstanceRegistry(registry: ProfileInstanceRegistry): Promise<void> {
    await writeJsonAtomic(PROFILE_INSTANCES_PATH, registry);
  }

  private async rememberInstance(
    profile: ProfileSummary,
    instance: InstanceSummary,
    instanceUrl: string,
  ): Promise<void> {
    const registry = await this.readInstanceRegistry();
    registry.instances[profile.id] = {
      profileId: profile.id,
      profileName: profile.name || profile.id,
      instanceId: cleanText(instance.id),
      port: String(instance.port),
      url: instanceUrl,
      updatedAt: new Date().toISOString(),
    };
    await this.saveInstanceRegistry(registry);
  }

  private async forgetInstance(profileId: string): Promise<void> {
    const registry = await this.readInstanceRegistry();
    if (!registry.instances[profileId]) return;
    delete registry.instances[profileId];
    await this.saveInstanceRegistry(registry);
  }

  private async isProfileInstanceUsable(
    api: PinchTabApi,
    allowEmptyTabs = false,
  ): Promise<boolean> {
    try {
      const health = await api.health();
      if (health.status !== "ok") return false;
      if (allowEmptyTabs) return true;
      const tabs = await api.request<Array<Record<string, unknown>>>("/tabs", {
        timeoutMs: 5_000,
        retries: 0,
      });
      const page = tabs.find((tab) => tab.type === "page" && typeof tab.id === "string");
      if (!page?.id) return false;
      const tabApi = api.withTab(String(page.id));
      const state = await tabApi.evaluate<string>("document.readyState");
      return state === "interactive" || state === "complete";
    } catch {
      return false;
    }
  }

  private async reusePersistedInstance(
    profile: ProfileSummary,
  ): Promise<PinchTabApi | undefined> {
    const registry = await this.readInstanceRegistry();
    const persisted = registry.instances[profile.id];
    if (!persisted?.port) return undefined;

    const instanceUrl =
      cleanText(persisted.url) || `http://127.0.0.1:${persisted.port}`;
    const api = new PinchTabApi(instanceUrl, this.token, `profile-${profile.id}`);

    debug(`探测已登记的 profile 实例：${profile.name} (${persisted.port})`);
    const deadline = Date.now() + PERSISTED_INSTANCE_PROBE_TIMEOUT_MS;
    while (Date.now() < deadline) {
      try {
        if (await this.isProfileInstanceUsable(api)) {
          debug(`复用已登记的 profile 实例：${profile.name} (${persisted.port})`);
          return api;
        }
      } catch (error) {
        // 503 means the preserved instance is still bringing its browser up.
        if (!(error instanceof PinchTabHttpError) || error.status !== 503) break;
      }
      await sleep(1000);
    }
    debug(`已登记的 profile 实例不可用，清理登记：${profile.name} (${persisted.port})`);
    await this.forgetInstance(profile.id);
    return undefined;
  }

  async ensureProfile(
    name: string,
    description: string,
    preferredId?: string,
  ): Promise<ProfileSummary> {
    const profiles = await this.manager.request<ProfileSummary[]>("/profiles");
    if (preferredId) {
      const byId = profiles.find((item) => item.id === preferredId);
      if (byId) return byId;
      warn(`profiles 中不存在已配置的 ${preferredId}，将重新创建 ${name}`);
    }
    const byName = profiles.find((item) => item.name === name);
    if (byName) return byName;

    const created = await this.manager.request<ProfileSummary>("/profiles", {
      body: { name, description },
    });
    if (!created?.id) {
      throw new AppError("PROFILE_CREATE_FAILED", `创建 profile ${name} 时未返回 ID`);
    }
    return { ...created, name: created.name || name };
  }

  private async terminateExistingProfileChrome(
    profile: ProfileSummary,
    profileDir: string,
  ): Promise<void> {
    if (process.platform !== "win32") return;
    const powershell = path.join(
      process.env.SystemRoot || "C:\\Windows",
      "System32",
      "WindowsPowerShell",
      "v1.0",
      "powershell.exe",
    );
    const escapedDir = profileDir.replace(/'/g, "''");
    let output = "";
    try {
      output = execFileSync(
        powershell,
        [
          "-NoProfile",
          "-NonInteractive",
          "-Command",
          "Get-CimInstance Win32_Process -Filter \"Name = 'chrome.exe'\" | " +
            `Where-Object { $_.CommandLine -like '*--user-data-dir=${escapedDir}*' -and ` +
            "$_.CommandLine -notmatch '--type=' } | " +
            "Select-Object -ExpandProperty ProcessId | ConvertTo-Json -Compress",
        ],
        { encoding: "utf8", windowsHide: true, timeout: 15_000 },
      ).trim();
    } catch (error) {
      debug(
        `无法扫描 profile ${profile.name} 的残留 Chrome，继续清理锁文件：${
          (error as Error).message
        }`,
      );
    }
    const processIds = [...new Set((output.match(/\d+/g) || []).map(Number))].filter(
      (pid) => Number.isInteger(pid) && pid > 4,
    );
    if (processIds.length > 0) {
      warn(
        `清理 profile ${profile.name} 的残留 Chrome：${processIds.join(" / ")}`,
      );
    }
    for (const pid of processIds) {
      try {
        execFileSync("taskkill.exe", ["/PID", String(pid), "/T", "/F"], {
          stdio: "ignore",
          windowsHide: true,
          timeout: 15_000,
        });
      } catch {
        // The process may already have exited.
      }
    }
    for (const name of [
      "SingletonLock",
      "SingletonCookie",
      "SingletonSocket",
      "DevToolsActivePort",
    ]) {
      await unlink(path.join(profileDir, name)).catch(() => undefined);
    }
    if (processIds.length > 0) await sleep(500);
  }

  private async stopExistingInstanceByName(name: string): Promise<void> {
    const instances = await this.manager
      .request<Array<Record<string, unknown>>>("/instances", {
        timeoutMs: 10_000,
        retries: 0,
      })
      .catch(() => []);
    const existing = instances.find(
      (instance) =>
        cleanText(instance.name) === name ||
        cleanText(instance.profileName) === name,
    );
    const instanceId = cleanText(existing?.id);
    if (!instanceId) return;
    warn(`停止同名旧 profile 实例：${name} (${instanceId})`);
    await this.manager
      .request(`/instances/${encodeURIComponent(instanceId)}/stop`, {
        body: {},
        timeoutMs: 30_000,
        retries: 0,
      })
      .catch(() => undefined);
    const deadline = Date.now() + 15_000;
    while (Date.now() < deadline) {
      const current = await this.manager
        .request<Array<Record<string, unknown>>>("/instances", {
          timeoutMs: 5_000,
          retries: 0,
        })
        .catch(() => []);
      if (
        !current.some(
          (instance) =>
            cleanText(instance.name) === name ||
            cleanText(instance.profileName) === name,
        )
      ) {
        return;
      }
      await sleep(500);
    }
  }

  async startProfile(profile: ProfileSummary): Promise<PinchTabApi> {
    const cached = this.profileApis.get(profile.id);
    if (cached && await this.isProfileInstanceUsable(cached, true)) {
      return cached;
    }
    this.profileApis.delete(profile.id);
    if (this.activeProfileId && this.activeProfileId !== profile.id) {
      throw new AppError(
        "PROFILE_SEQUENTIAL_BARRIER",
        `上一个 profile 尚未关闭，禁止启动下一个账号：${this.activeProfileId} -> ${profile.id}`,
      );
    }
    this.activeProfileId = profile.id;
    try {
      const api = await this.startProfileUnlocked(profile);
      this.profileApis.set(profile.id, api);
      return api;
    } catch (error) {
      this.activeProfileId = undefined;
      throw error;
    }
  }

  private async startProfileUnlocked(profile: ProfileSummary): Promise<PinchTabApi> {
    const persistedApi = await this.reusePersistedInstance(profile);
    if (persistedApi) return persistedApi;

    let instance: InstanceSummary | undefined;
    const existing = await this.manager
      .request<InstanceSummary>(`/profiles/${encodeURIComponent(profile.id)}/instance`)
      .catch(() => undefined);
    if (existing?.port && !["stopped", "error", "exited"].includes(String(existing.status || ""))) {
      instance = existing;
    } else {
      try {
        instance = await this.manager.request<InstanceSummary>(
          `/profiles/${encodeURIComponent(profile.id)}/start`,
          {
            body: { headless: !this.options.headed },
            timeoutMs: PROFILE_START_TIMEOUT_MS,
          },
        );
      } catch (error) {
        const fallbackInstance = await this.manager
          .request<InstanceSummary>(`/profiles/${encodeURIComponent(profile.id)}/instance`)
          .catch(() => undefined);
        if (!fallbackInstance?.port) throw error;
        instance = fallbackInstance;
      }
    }

    if (!instance?.port) {
      throw new AppError("PROFILE_START_FAILED", `profile ${profile.name} 未返回实例端口`);
    }
    const instanceUrl =
      String(instance.url || `http://127.0.0.1:${instance.port}`).replace(/\/$/, "");
    const api = new PinchTabApi(instanceUrl, this.token, `profile-${profile.id}`);
    await this.rememberInstance(profile, instance, instanceUrl);

    const deadline = Date.now() + PROFILE_START_TIMEOUT_MS;
    while (Date.now() < deadline) {
      if (await this.isProfileInstanceUsable(api, true)) {
        log(`profile 浏览器已就绪：${profile.name}`);
        return api;
      }
      const state = await this.manager
        .request<InstanceSummary>(`/profiles/${encodeURIComponent(profile.id)}/instance`, {
          timeoutMs: 5_000,
          retries: 0,
        })
        .catch(() => undefined);
      const status = String(state?.status || "").toLocaleLowerCase();
      if (["error", "exited", "stopped"].includes(status)) {
        throw new AppError(
          "PROFILE_BROWSER_EXITED",
          `profile ${profile.name} 浏览器在就绪前退出（${status}）`,
        );
      }
      await sleep(750);
    }

    throw new AppError(
      "PROFILE_BROWSER_NOT_READY",
      `profile ${profile.name} 浏览器未在实例 ${instanceUrl} 就绪。请检查 logs/pinchtab.log。`,
    );
  }

  async stopProfile(profile: ProfileSummary): Promise<boolean> {
    try {
      return await this.stopProfileInstance(profile);
    } finally {
      this.profileApis.delete(profile.id);
      this.authenticatedProfiles.delete(profile.id);
      if (this.activeProfileId === profile.id) {
        this.activeProfileId = undefined;
      }
    }
  }

  markFacebookAuthenticated(profileId: string): void {
    this.authenticatedProfiles.add(profileId);
  }

  isFacebookAuthenticated(profileId: string): boolean {
    return this.authenticatedProfiles.has(profileId);
  }

  private async stopProfileInstance(profile: ProfileSummary): Promise<boolean> {
    let stopRequested = false;
    let lastError: unknown;
    for (let attempt = 1; attempt <= 2; attempt++) {
      try {
        await this.manager.request(
          `/profiles/${encodeURIComponent(profile.id)}/stop`,
          {
            body: {},
            timeoutMs: 60_000,
            retries: 0,
          },
        );
        stopRequested = true;
        break;
      } catch (error) {
        lastError = error;
        if (error instanceof PinchTabHttpError && error.status === 404) {
          await this.forgetInstance(profile.id);
          return true;
        }
        warn(
          `停止 profile ${profile.id} 请求失败（${attempt}/2）：${(error as Error).message}`,
        );
        await sleep(500);
      }
    }
    if (!stopRequested) {
      warn(`profile ${profile.id} 未能成功发出停止请求：${String(lastError)}`);
      return false;
    }

    const deadline = Date.now() + 30_000;
    while (Date.now() < deadline) {
      try {
        const instance = await this.manager.request<InstanceSummary>(
          `/profiles/${encodeURIComponent(profile.id)}/instance`,
          { timeoutMs: 5_000, retries: 0 },
        );
        const status = String(instance?.status || "").toLocaleLowerCase();
        if (!instance?.port || status === "stopped" || status === "error") {
          await this.forgetInstance(profile.id);
          return true;
        }
      } catch (error) {
        if (error instanceof PinchTabHttpError && error.status === 404) {
          await this.forgetInstance(profile.id);
          return true;
        }
        lastError = error;
      }
      await sleep(500);
    }
    warn(`profile ${profile.id} 停止确认超时：${String(lastError || "")}`);
    return false;
  }
}

async function withFacebookAccountsLock<T>(
  accountsPath: string,
  task: () => Promise<T>,
): Promise<T> {
  const lockPath = `${accountsPath}.lock`;
  const deadline = Date.now() + 10_000;
  let lockHandle: Awaited<ReturnType<typeof open>> | undefined;
  while (!lockHandle) {
    try {
      lockHandle = await open(lockPath, "wx");
    } catch (error) {
      const code = (error as NodeJS.ErrnoException).code;
      if (code !== "EEXIST" || Date.now() >= deadline) {
        throw error;
      }
      await sleep(50);
    }
  }
  try {
    return await task();
  } finally {
    await lockHandle.close().catch(() => undefined);
    await unlink(lockPath).catch(() => undefined);
  }
}

async function saveFacebookProfileId(
  accountsPath: string,
  username: string,
  profileId: string,
): Promise<void> {
  await withFacebookAccountsLock(accountsPath, async () => {
    const accounts = await readJson<AccountsFile>(accountsPath);
    const account = accounts.facebook.find((item) => item.username === username);
    if (!account) {
      throw new AppError("ACCOUNT_NOT_FOUND", `accounts.json 中找不到 Facebook 账号 ${username}`);
    }
    account.profileId = profileId;
    await writeJsonAtomic(accountsPath, accounts);
  });
}

async function saveFacebookNeedVerify(
  accountsPath: string,
  username: string,
  needVerify = true,
): Promise<void> {
  await withFacebookAccountsLock(accountsPath, async () => {
    const accounts = await readJson<AccountsFile>(accountsPath);
    const account = accounts.facebook.find((item) => item.username === username);
    if (!account) {
      throw new AppError("ACCOUNT_NOT_FOUND", `accounts.json 中找不到账号 ${username}`);
    }
    if (account.needVerify === needVerify) return;
    account.needVerify = needVerify;
    await writeJsonAtomic(accountsPath, accounts);
  });
}

function isFacebookHumanVerificationTimeout(error: unknown): boolean {
  return (
    error instanceof AppError &&
    error.code === "FACEBOOK_HUMAN_VERIFICATION_TIMEOUT"
  );
}

function currentShanghaiDate(): string {
  const parts = new Intl.DateTimeFormat("en-CA", {
    timeZone: "Asia/Shanghai",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
  }).formatToParts(new Date());
  const value = (type: Intl.DateTimeFormatPartTypes) =>
    parts.find((part) => part.type === type)?.value || "";
  return `${value("year")}-${value("month")}-${value("day")}`;
}

async function saveFacebookPublishedDate(
  accountsPath: string,
  username: string,
  date = currentShanghaiDate(),
): Promise<void> {
  await withFacebookAccountsLock(accountsPath, async () => {
    const accounts = await readJson<AccountsFile>(accountsPath);
    const account = accounts.facebook.find((item) => item.username === username);
    if (!account) {
      throw new AppError(
        "ACCOUNT_NOT_FOUND",
        `accounts.json 中找不到 Facebook 账号 ${username}`,
      );
    }
    account.lastPublishedDate = date;
    await writeJsonAtomic(accountsPath, accounts);
  });
}

async function findVisibleClickableByText(
  api: PinchTabApi,
  texts: string[],
  scopeSelector?: string,
): Promise<{ selector: string; text: string } | null> {
  const expression = (() => {
    const scope = scopeSelector
      ? `document.querySelector(${JSON.stringify(scopeSelector)})`
      : "document.body";
    return `(() => {
      ${cssPathFunction()}
      const wanted = ${JSON.stringify(texts)}.map((x) => x.toLocaleLowerCase().replace(/\\s+/g, ''));
      const scope = ${scope};
      if (!scope) return null;
      const candidates = [...scope.querySelectorAll('button, a, [role="button"], input[type="button"], input[type="submit"]')];
      let best = null;
      let bestScore = -Infinity;
      for (const el of candidates) {
        const style = getComputedStyle(el);
        const rect = el.getBoundingClientRect();
        if (style.display === 'none' || style.visibility === 'hidden' || Number(style.opacity || 1) < 0.05 || style.pointerEvents === 'none' || rect.width < 2 || rect.height < 2) continue;
        const raw = (el.innerText || el.value || el.getAttribute('aria-label') || el.getAttribute('title') || '').trim();
        const normalized = raw.toLocaleLowerCase().replace(/\\s+/g, '');
        const index = wanted.findIndex((item) => normalized === item || normalized.includes(item));
        if (index >= 0) {
          let score = (normalized === wanted[index] ? 200 : 100) - index * 10;
          if (el.tagName === 'BUTTON') score += 30;
          if (el.closest('header, [role="banner"], nav')) score += 20;
          if (score > bestScore) {
            bestScore = score;
            best = { selector: cssPath(el), text: raw };
          }
        }
      }
      return best;
    })()`;
  })();
  return api.evaluate<{ selector: string; text: string } | null>(expression);
}

async function clickVisibleText(
  api: PinchTabApi,
  texts: string[],
  scopeSelector?: string,
): Promise<string> {
  const found = await findVisibleClickableByText(api, texts, scopeSelector);
  if (!found) {
    throw new AppError("CLICKABLE_NOT_FOUND", `找不到按钮：${texts.join(" / ")}`);
  }
  if (process.env.PINCHTAB_DEBUG === "1") {
    log(`点击可见控件：${found.text} (${found.selector})`);
  }
  await api.humanClick(found.selector);
  return found.selector;
}

async function clickTextElementAnyMode(
  api: PinchTabApi,
  texts: string[],
): Promise<void> {
  const selector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const wanted = ${JSON.stringify(texts)}.map((x) => x.toLocaleLowerCase().replace(/\\s+/g, ''));
    const candidates = [...document.querySelectorAll('button, a, [role="button"], input[type="button"], input[type="submit"]')];
    for (const el of candidates) {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      if (rect.width < 2 || rect.height < 2 || style.display === 'none' || style.visibility === 'hidden') continue;
      const raw = (el.innerText || el.textContent || el.value || el.getAttribute('aria-label') || '').trim();
      const normalized = raw.toLocaleLowerCase().replace(/\\s+/g, '');
      if (wanted.some((item) => normalized === item || normalized.includes(item))) return cssPath(el);
    }
    return null;
  })()`);
  if (!selector) {
    throw new AppError("CLICKABLE_NOT_FOUND", `找不到按钮：${texts.join(" / ")}`);
  }
  try {
    await api.clickCenter(selector);
    return;
  } catch {
    // Fall back to PinchTab's selector-based click modes.
  }
  for (const mode of [undefined, "dom", "dispatch"] as const) {
    try {
      await api.action({
        kind: "click",
        selector,
        ...(mode ? { mode } : { humanize: true }),
      });
      return;
    } catch {
      // Try the next mode.
    }
  }
  throw new AppError("CLICK_FAILED", `按钮无法点击：${texts.join(" / ")}`);
}

async function clickAnyVisibleTextCenter(
  api: PinchTabApi,
  texts: string[],
): Promise<boolean> {
  const point = await api.evaluate<{ x: number; y: number } | null>(`(() => {
    const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim().toLocaleLowerCase();
    const wanted = ${JSON.stringify(texts)}.map(clean);
    const candidates = [...document.querySelectorAll('button, [role="button"], [role="radio"], a, div, span')];
    const matches = candidates.filter((el) => {
      const text = clean(el.innerText || el.textContent || el.getAttribute('aria-label') || '');
      if (!text || !wanted.some((item) => text === item || text.includes(item))) return false;
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 2 && rect.height > 2 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        Number(style.opacity || 1) > 0.05;
    });
    if (!matches.length) return null;
    matches.sort((a, b) => {
      const ar = a.getBoundingClientRect();
      const br = b.getBoundingClientRect();
      return ar.width * ar.height - br.width * br.height;
    });
    const rect = matches[0].getBoundingClientRect();
    return { x: rect.left + rect.width / 2, y: rect.top + rect.height / 2 };
  })()`);
  if (!point) return false;
  await api.action({ kind: "mouse-move", x: point.x, y: point.y });
  await api.action({ kind: "mouse-down", button: "left" });
  await api.action({ kind: "mouse-up", button: "left" });
  return true;
}

async function dismissTopLevelPopup(api: PinchTabApi): Promise<boolean> {
  const selector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const candidates = [...document.querySelectorAll('button, [role="button"]')].filter((el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      const text = (el.innerText || el.getAttribute('aria-label') || el.getAttribute('title') || '').replace(/\\s+/g, '').toLowerCase();
      return rect.width > 2 && rect.height > 2 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        /^(关闭|close|×|x|我知道了|gotit|ok)$/.test(text);
    });
    if (!candidates.length) return null;
    // Prefer a close control that belongs to a dialog or modal.
    const preferred = candidates.find((el) => el.closest('[role="dialog"], .ant-modal, [class*="modal"], [class*="popup"]')) || candidates[0];
    return cssPath(preferred);
  })()`);
  if (!selector) return false;
  await api.humanClick(selector).catch(() => undefined);
  await sleep(300);
  return true;
}

async function dismissTwoFactorPopups(api: PinchTabApi): Promise<void> {
  for (let attempt = 0; attempt < 5; attempt++) {
    const hasPopup = await api.evaluate<boolean>(`(() => {
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      };
      return [...document.querySelectorAll('[role="dialog"], .ant-modal, [class*="modal"]')]
        .some(visible) ||
        [...document.querySelectorAll('*')].some(
          (el) => visible(el) && (el.innerText || '').trim() === '关闭2小时',
        );
    })()`).catch(() => false);
    if (!hasPopup) return;

    // This site's "关闭2小时" control is a clickable div.footer, not a button.
    const dismissed =
      (await clickAnyVisibleTextCenter(api, ["关闭2小时"])) ||
      (await dismissTopLevelPopup(api));
    if (!dismissed) return;
    await sleep(450);
  }
}

async function clickAndWaitForCondition(
  api: PinchTabApi,
  selector: string,
  condition: string,
  timeoutMs = 6000,
): Promise<void> {
  for (const mode of [undefined, "dom", "dispatch"] as const) {
    try {
      await api.action({
        kind: "click",
        selector,
        ...(mode ? { mode } : { humanize: true }),
      });
      const deadline = Date.now() + timeoutMs;
      while (Date.now() < deadline) {
        if (await api.evaluate<boolean>(`(() => { try { return !!(${condition}); } catch { return false; } })()`)) {
          return;
        }
        await sleep(250);
      }
    } catch {
      // Try a lower-level click mode.
    }
  }
  throw new AppError("CLICK_NO_EFFECT", `点击后页面未进入预期状态：${selector}`);
}

function cssPathFunction(): string {
  return `
    function cssEscape(value) {
      if (globalThis.CSS?.escape) return CSS.escape(String(value));
      return String(value).replace(/[^a-zA-Z0-9_-]/g, (ch) => '\\\\' + ch);
    }
    function cssPath(node) {
      if (!node || node.nodeType !== 1) return '';
      if (node.id && document.querySelectorAll('#' + cssEscape(node.id)).length === 1) {
        return '#' + cssEscape(node.id);
      }
      const parts = [];
      let el = node;
      while (el && el !== document.documentElement) {
        let part = el.tagName.toLowerCase();
        const parent = el.parentElement;
        if (parent) {
          const siblings = [...parent.children].filter((item) => item.tagName === el.tagName);
          if (siblings.length > 1) part += ':nth-of-type(' + (siblings.indexOf(el) + 1) + ')';
        }
        parts.unshift(part);
        if (el === document.body) break;
        el = parent;
      }
      return parts.join(' > ');
    }
  `;
}

async function findControlSelector(
  api: PinchTabApi,
  labels: string[],
  kind: "input" | "textarea" | "contenteditable" | "any" = "any",
  scopeSelector = "document",
): Promise<string> {
  const expression = `(() => {
    ${cssPathFunction()}
    const labels = ${JSON.stringify(labels)}.map((x) => x.toLocaleLowerCase());
    const root = ${scopeSelector};
    if (!root) return null;
    let candidates = [];
    if (${JSON.stringify(kind)} !== 'contenteditable') {
      candidates = [...root.querySelectorAll(${JSON.stringify(
        kind === "input"
          ? "input"
          : kind === "textarea"
            ? "textarea"
            : "input, textarea",
      )})];
    }
    if (${JSON.stringify(kind)} === 'contenteditable' || ${JSON.stringify(kind)} === 'any') {
      candidates.push(...root.querySelectorAll('[contenteditable="true"], [role="textbox"]'));
    }
    const score = (el) => {
      const aria = (el.getAttribute('aria-label') || '').toLocaleLowerCase();
      const placeholder = (el.getAttribute('placeholder') || '').toLocaleLowerCase();
      const name = (el.getAttribute('name') || '').toLocaleLowerCase();
      const associatedLabel = [...root.querySelectorAll('label')]
        .filter((label) => (el.id && label.htmlFor === el.id) || label.contains(el))
        .map((label) => label.innerText || '')
        .join(' ')
        .toLocaleLowerCase();
      const fieldText = [aria, placeholder, name, associatedLabel].join(' ');
      let best = -1;
      for (const label of labels) {
        if (aria === label || placeholder === label) best = Math.max(best, 100);
        else if (fieldText.includes(label)) best = Math.max(best, 70);
      }
      const style = getComputedStyle(el);
      const rect = el.getBoundingClientRect();
      if (style.display === 'none' || style.visibility === 'hidden' || rect.width < 2 || rect.height < 2) {
        best -= 1000;
      }
      if (el.disabled) best -= 1000;
      return best;
    };
    candidates.sort((a, b) => score(b) - score(a));
    return candidates.length && score(candidates[0]) >= 0 ? cssPath(candidates[0]) : null;
  })()`;
  const selector = await api.evaluate<string | null>(expression);
  if (!selector) {
    throw new AppError(
      "FIELD_NOT_FOUND",
      `找不到表单控件：${labels.join(" / ")}（${kind}）`,
    );
  }
  return selector;
}

async function isVisibleLoginLink(api: PinchTabApi): Promise<boolean> {
  return api.evaluate<boolean>(`(() => {
    return [...document.querySelectorAll('a, [role="button"], button')].some((el) => {
      const text = (el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, '');
      const style = getComputedStyle(el);
      const rect = el.getBoundingClientRect();
      return (text === '登录' || text.toLowerCase() === 'log in') &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        rect.width > 2 && rect.height > 2;
    });
  })()`);
}

async function ensureWangLogin(api: PinchTabApi, credentials: WangAccount, options: CliOptions): Promise<void> {
  if (!(await api.url()).includes("/h5/next/abroad/home")) {
    await api.navigate(WANG_HOME_URL);
  }
  await api.waitForText("任务中心", 30000);

  if (!(await isVisibleLoginLink(api))) {
    debug("王牌智媒已登录");
    return;
  }

  debug("王牌智媒未登录，开始密码登录");
  const loginButton = await findVisibleClickableByText(api, ["登录"]);
  if (!loginButton) {
    throw new AppError("WANG_LOGIN_BUTTON_NOT_FOUND", "王牌智媒页面找不到登录按钮");
  }
  await clickAndWaitForCondition(
    api,
    loginButton.selector,
    `(document.body?.innerText || '').includes('密码登录') || !!document.querySelector('input[placeholder="请输入手机号"]')`,
    10000,
  );
  const passwordTab = await findVisibleClickableByText(api, ["密码登录"]);
  if (!passwordTab) {
    throw new AppError("WANG_PASSWORD_TAB_NOT_FOUND", "王牌智媒登录弹窗找不到“密码登录”");
  }
  await clickAndWaitForCondition(
    api,
    passwordTab.selector,
    `!!document.querySelector('input[placeholder="请输入密码"]')`,
    10000,
  );

  const phoneSelector = 'input[placeholder="请输入手机号"]';
  const passwordSelector = 'input[placeholder="请输入密码"]';
  await api.typeHuman(phoneSelector, credentials.account, options);
  await jitter(options, 0.5);
  await api.typeHuman(passwordSelector, credentials.password, options);
  await jitter(options, 0.8);
  const submit = await findVisibleClickableByText(
    api,
    ["登录", "登录/注册"],
    '[role="dialog"]',
  );
  if (!submit) {
    throw new AppError("WANG_LOGIN_SUBMIT_NOT_FOUND", "王牌智媒登录弹窗找不到提交按钮");
  }
  await api.humanClick(submit.selector);
  await api.waitForExpression(
    `!document.querySelector('[role="dialog"]') && ![...document.querySelectorAll('button')].some((el) => (el.innerText || '').trim() === '登录')`,
    45000,
    "王牌智媒登录完成",
  );
  debug("王牌智媒登录成功");
}

async function clickEnglishFilter(api: PinchTabApi): Promise<void> {
  const filterCondition = `(() => {
      const cards = [...document.querySelectorAll('.lv8cf8m > .lswqcl8')];
      const languages = cards.map((card) =>
        [...card.querySelectorAll('.s1lohui7 .l1i1veny')]
          .map((el) => (el.textContent || '').replace(/\\s+/g, ''))
          .find(Boolean) || ''
      ).filter(Boolean);
      return cards.length >= 6 && languages.length >= 6 && languages.every((lang) => lang === '英语');
    })()`;
  if (await api.evaluate<boolean>(filterCondition).catch(() => false)) {
    debug("英语短剧分类已选中");
    return;
  }
  await api.waitForExpression(
    `[...document.querySelectorAll('div, span')].some((el) => {
      const text = (el.textContent || '').replace(/\\s+/g, '');
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return text === '英语' && !el.closest('.lv8cf8m') &&
        rect.width > 2 && rect.height > 2 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        Number(style.opacity || 1) > 0.05;
    })`,
    30000,
    "英语分类控件加载",
  );
  const selector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const labels = [...document.querySelectorAll('div, span')].filter((el) => {
      const text = (el.textContent || '').replace(/\\s+/g, '');
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return text === '英语' && !el.closest('.lv8cf8m') &&
        rect.width > 2 && rect.height > 2 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        Number(style.opacity || 1) > 0.05;
    });
    labels.sort((a, b) => (a.textContent || '').length - (b.textContent || '').length);
    return labels.length ? cssPath(labels[0]) : null;
  })()`);
  if (!selector) {
    throw new AppError("ENGLISH_FILTER_NOT_FOUND", "王牌智媒页面找不到“英语”分类");
  }
  try {
    await api.clickCenter(selector);
    await api.waitForExpression(filterCondition, 8000, "英语短剧分类");
  } catch {
    try {
      await clickAndWaitForCondition(api, selector, filterCondition, 16000);
    } catch {
      warn("英语分类点击未使页面全部刷新为英语，将继续按卡片语言字段只选择英语卡片");
      await api.waitForExpression(
        `document.querySelectorAll('.lv8cf8m > .lswqcl8').length > 0`,
        20000,
        "短剧卡片",
      );
      return;
    }
  }
  await api.waitForNetworkIdle(15000);
  await sleep(1000);
  log("已切换到英语短剧分类");
}

async function extractDramaCards(
  api: PinchTabApi,
): Promise<Array<{ index: number; title: string; text: string }>> {
  return api.evaluate<
    Array<{ index: number; title: string; text: string; language: string }>
  >(`(() => {
    const clean = (s) => (s || '').replace(/\\s+/g, ' ').trim();
    return [...document.querySelectorAll('.lv8cf8m > .lswqcl8')].map((card, index) => {
      const alt = clean(card.querySelector('.i1kaa07c img')?.alt || '');
      const spans = [...card.querySelectorAll('.t11n2ybg .t1asqnuw')].map((el) => clean(el.textContent));
      const last = spans.length ? spans[spans.length - 1] : '';
      const parsed = alt || last.replace(/^(复仇|浪漫|黑帮|超能力|狼人)\\s+/u, '');
      const language = clean(
        [...card.querySelectorAll('.s1lohui7 .l1i1veny')]
          .map((el) => el.textContent)
          .find(Boolean) || ''
      );
      return { index, title: parsed, text: clean(card.innerText), language };
    }).filter((item) => item.title && item.language === '英语');
  })()`);
}

async function clickNextDramaPage(api: PinchTabApi): Promise<boolean> {
  const selector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const candidates = [...document.querySelectorAll('button')].filter((el) => {
      const aria = (el.getAttribute('aria-label') || '').toLowerCase();
      const text = (el.innerText || '').trim();
      const cls = String(el.className || '');
      const disabled = el.disabled || el.getAttribute('aria-disabled') === 'true';
      const isNext = aria.includes('next') || aria.includes('下一页') || text === '下一页' || cls.includes('double-right') || cls.includes('right');
      return isNext && !disabled && el.getBoundingClientRect().width > 0;
    });
    if (!candidates.length) return null;
    return cssPath(candidates[candidates.length - 1]);
  })()`);
  if (!selector) return false;
  const before = await api.evaluate<string>(
    `[...document.querySelectorAll('.lv8cf8m > .lswqcl8')].map((x) => x.innerText).join('|')`,
  );
  await api.humanClick(selector);
  await api.waitForExpression(
    `[...document.querySelectorAll('.lv8cf8m > .lswqcl8')].map((x) => x.innerText).join('|') !== ${JSON.stringify(before)}`,
    30000,
    "王牌智媒下一页",
  );
  return true;
}

async function extractPromotion(api: PinchTabApi): Promise<{
  title: string;
  promotionText: string;
  promotionLink: string;
  detailUrl: string;
}> {
  const data = await api.evaluate<{
    title: string;
    promotionText: string;
    promotionLink: string;
  }>(`(() => {
    const clean = (s) => (s || '').replace(/\\r/g, '').trim();
    const all = [...document.querySelectorAll('*')];
    const label = all.find((el) => clean(el.textContent) === '推广文案' && el.children.length === 0);
    const block = label?.closest('.l1cj2vic');
    const copy = clean(block?.querySelector('.t384zc1')?.innerText || '');
    const title = clean(document.querySelector('.t9h8ex1')?.textContent || document.querySelector('h1')?.textContent || '');
    const allText = clean(document.body.innerText);
    const links = [...allText.matchAll(/https:\\/\\/[^\\s]+/g)].map((m) => m[0]);
    const promotionLink = links.find((item) => item.includes('/ab_short/')) || '';
    return { title, promotionText: copy, promotionLink };
  })()`);
  const detailUrl = await api.url();
  if (!data.title || !data.promotionText) {
    throw new AppError(
      "PROMOTION_EXTRACT_FAILED",
      "未从王牌智媒任务详情提取到短剧英文名称或推广文案",
      { detailUrl },
    );
  }
  return { ...data, detailUrl };
}

async function selectUnpublishedDramas(
  api: PinchTabApi,
  published: string[],
  options: CliOptions,
  count: number,
  excludedTitles: string[] = [],
): Promise<DramaSelection[]> {
  const publishedKeys = new Set(
    [...published, ...excludedTitles].map(normalizedTitle),
  );
  const selectedKeys = new Set<string>();
  const selected: DramaSelection[] = [];

  await ensureWangLogin(api, (await readJson<AccountsFile>(ACCOUNTS_PATH)).wangpaizhimei, options);
  await clickEnglishFilter(api);
  await api.waitForExpression(
    `document.querySelectorAll('.lv8cf8m > .lswqcl8').length > 0`,
    10_000,
    "王牌智媒英语短剧卡片",
  );

  for (let page = 1; page <= options.maxDramaPages && selected.length < count; page++) {
    let cards: Awaited<ReturnType<typeof extractDramaCards>> = [];
    for (let attempt = 0; attempt < 8; attempt++) {
      cards = await extractDramaCards(api);
      if (cards.length > 0) break;
      await sleep(1000);
      await api.waitForNetworkIdle(10000);
    }
    if (cards.length === 0) {
      throw new AppError("DRAMA_CARDS_EMPTY", "英语类别没有找到短剧卡片");
    }
    for (const card of cards) {
      if (selected.length >= count) break;
      const titleKey = normalizedTitle(card.title);
      if (!titleKey || publishedKeys.has(titleKey) || selectedKeys.has(titleKey)) continue;

      debug(`发现未发布短剧：${card.title}`);
      const cardPromotionSelector = await api.evaluate<string | null>(`(() => {
        ${cssPathFunction()}
        const card = [...document.querySelectorAll('.lv8cf8m > .lswqcl8')]
          .find((item) => (item.querySelector('img')?.alt || '').trim() === ${JSON.stringify(card.title)});
        const button = card?.querySelector('.b14f895c');
        return button ? cssPath(button) : null;
      })()`);
      if (!cardPromotionSelector) {
        throw new AppError(
          "PROMOTION_CARD_NOT_FOUND",
          `短剧“${card.title}”的推广按钮已从页面消失`,
        );
      }

      let navigatedToDetail = false;
      for (let attempt = 0; attempt < 4 && !navigatedToDetail; attempt++) {
        try {
          if (attempt % 2 === 0) {
            await api.clickCenter(cardPromotionSelector);
          } else {
            await api.dispatchPointerClick(cardPromotionSelector);
          }
          await api.waitForExpression(
            `location.href.includes('/taskDetail')`,
            5000,
            "王牌智媒任务详情跳转",
          );
          navigatedToDetail = true;
        } catch {
          await sleep(700);
        }
      }
      if (!navigatedToDetail) {
        throw new AppError(
          "PROMOTION_CARD_CLICK_FAILED",
          `短剧“${card.title}”的推广按钮点击四次后仍未跳转`,
        );
      }

      await api.waitForExpression(
        `location.href.includes('/taskDetail') && !!document.querySelector('.t384zc1') && !!document.querySelector('.t9h8ex1')`,
        45000,
        `短剧“${card.title}”推广详情`,
      );
      if (await isVisibleLoginLink(api)) {
        throw new AppError(
          "WANG_LOGIN_EXPIRED",
          "点击推广时王牌智媒登录失效，请重新运行脚本登录",
        );
      }
      const promotion = await extractPromotion(api);
      const promotionKey = normalizedTitle(promotion.title);
      if (!publishedKeys.has(promotionKey) && !selectedKeys.has(promotionKey)) {
        selected.push(promotion);
        selectedKeys.add(promotionKey);
        log(`已读取推广文案（${selected.length}/${count}）：${promotion.title}`);
      }

      if (selected.length < count) {
        await api.goBack();
        await api.waitForExpression(
          `location.href.includes('/h5/next/abroad/home')`,
          30000,
          "返回王牌智媒短剧列表",
        );
        await api.waitForExpression(
          `document.querySelectorAll('.lv8cf8m > .lswqcl8').length > 0`,
          30000,
          "王牌智媒短剧卡片恢复",
        );
        await api.waitForNetworkIdle(15000);
      }
    }

    if (selected.length >= count) break;
    debug(`王牌智媒第 ${page} 页已采集完毕，尝试下一页`);
    if (!(await clickNextDramaPage(api))) {
      throw new AppError(
        "ALL_DRAMAS_PUBLISHED",
        `已检查 ${page} 页，只找到 ${selected.length}/${count} 个未发布短剧`,
      );
    }
    await jitter(options);
  }

  if (selected.length < count) {
    throw new AppError(
      "DRAMA_PAGE_LIMIT",
      `已达到 --max-drama-pages=${options.maxDramaPages}，只找到 ${selected.length}/${count} 个未发布短剧`,
    );
  }
  return selected;
}

async function ensureBigSpyLogin(
  api: PinchTabApi,
  credentials: WangAccount,
  options: CliOptions,
): Promise<void> {
  await api.navigate(BIGSPY_AD_LIBRARY_URL);
  await api.waitForExpression(
    `document.readyState === 'complete' && (
      !!document.querySelector('#email') ||
      !!document.querySelector('input[placeholder="搜索 广告文案/广告主名称/包名/开发者名称/投放主页"]')
    )`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "BigSpy 广告库或登录页",
  );

  let needsLogin = await api.evaluate<boolean>(`!!document.querySelector('#email')`);
  if (!needsLogin) {
    debug("BigSpy 已登录");
  } else {
    if (!(await api.url()).includes("/login")) {
      await api.navigate("https://app.bigspy.com/zh/login");
      await api.waitForExpression(
        `document.readyState === 'complete' && !!document.querySelector('#email')`,
        FACEBOOK_AUTH_TIMEOUT_MS,
        "BigSpy 登录页",
      );
    }
    debug("BigSpy 未登录，开始登录");
    await api.fill("#email", credentials.account);
    await api.fill("#password", credentials.password);
    await jitter(options, 0.5);
    const loginButton = await findVisibleClickableByText(api, ["登录"]);
    if (!loginButton) {
      throw new AppError("BIGSPY_LOGIN_BUTTON_NOT_FOUND", "BigSpy 登录页找不到登录按钮");
    }
    await clickAndWaitForCondition(
      api,
      loginButton.selector,
      `!location.pathname.includes('/login') && !document.querySelector('#password')`,
      60000,
    );
    debug("BigSpy 登录成功");
  }

  if (!(await api.url()).includes("/adspy/")) {
    await api.navigate(BIGSPY_AD_LIBRARY_URL);
  }
  await api.waitForExpression(
    `document.readyState === 'complete' && (
      !!document.querySelector('input[placeholder="搜索 广告文案/广告主名称/包名/开发者名称/投放主页"]') ||
      !!document.querySelector('#email')
    )`,
    60000,
    "BigSpy 广告库",
  );
  if (await api.evaluate<boolean>(`!!document.querySelector('#email')`)) {
    throw new AppError("BIGSPY_LOGIN_FAILED", "BigSpy 登录后仍回到登录页");
  }
  await api.waitForExpression(
    `document.querySelectorAll('[data-testid="ad-list-grid"] article').length > 0 ||
     (document.body?.innerText || '').includes('今日搜索次数已用完')`,
    BIGSPY_RESULT_TIMEOUT_MS,
    "BigSpy 第一页广告加载",
  );
}

async function applyBigSpyFilters(
  api: PinchTabApi,
  title: string,
  options: CliOptions,
): Promise<boolean> {
  const selectedTool = await api.evaluate<boolean>(
    `(document.body?.innerText || '').includes('行业: 工具') || (document.body?.innerText || '').includes('行业：工具')`,
  );
  if (!selectedTool) {
    await clickVisibleText(api, ["工具"]).catch(() => undefined);
  }
  await api.check("#is_theater").catch(() => {
    debug("BigSpy 当前布局未显示独立短剧复选框，继续进行关键词搜索");
  });
  // Move the pointer away so a hover tooltip cannot cover the search input.
  await api.action({ kind: "mouse-move", x: 1100, y: 680 }).catch(() => undefined);
  await api.action({ kind: "press", key: "Escape" }).catch(() => undefined);
  await sleep(500);
  const selector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const candidates = [...document.querySelectorAll('input')].filter((el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return (el.getAttribute('placeholder') || '') === '搜索 广告文案/广告主名称/包名/开发者名称/投放主页' &&
        rect.width > 2 && rect.height > 2 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        Number(style.opacity || 1) > 0.05;
    });
    return candidates.length ? cssPath(candidates[candidates.length - 1]) : null;
  })()`);
  if (!selector) {
    throw new AppError("BIGSPY_SEARCH_INPUT_NOT_FOUND", "BigSpy 页面找不到可见搜索框");
  }
  if (process.env.PINCHTAB_DEBUG === "1") {
    log(`BigSpy 搜索框：${selector}`);
  }
  try {
    await api.fill(selector, title);
  } catch {
    try {
      await api.focusControl(selector);
      await api.typeFocused(title, selector);
    } catch {
      debug("BigSpy 搜索框禁止指针聚焦，改用原生输入事件写入关键词");
      await api.setInputValue(selector, title);
    }
  }
  await jitter(options, 0.6);
  await api.waitForExpression(
    `(() => {
      const el = document.querySelector(${JSON.stringify(selector)});
      return !!el && String(el.value || '').trim() === ${JSON.stringify(title)};
    })()`,
    15000,
    "BigSpy 关键词已写入",
  );
  await api.waitForExpression(
    `[...document.querySelectorAll('button, [role="button"]')].some((el) => {
      const text = (el.innerText || '').replace(/\\s+/g, '');
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return /搜索/i.test(text) && rect.width > 2 && rect.height > 2 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        Number(style.opacity || 1) > 0.05;
    })`,
    15000,
    "BigSpy 搜索按钮",
  );
  if (process.env.PINCHTAB_DEBUG === "1") {
    const searchButtons = await api.evaluate<Array<Record<string, unknown>>>(`(() => {
      const clean = (s) => (s || '').replace(/\\s+/g, '').toLowerCase();
      return [...document.querySelectorAll('button, [role="button"], input[type="submit"]')]
        .filter((el) => clean(el.innerText || el.textContent || el.value || '').includes('搜索'))
        .map((el) => {
          const rect = el.getBoundingClientRect();
          const style = getComputedStyle(el);
          return {
            tag: el.tagName,
            text: (el.innerText || el.textContent || el.value || '').trim(),
            disabled: !!el.disabled,
            ariaDisabled: el.getAttribute('aria-disabled'),
            type: el.getAttribute('type'),
            pointerEvents: style.pointerEvents,
            rect: { x: rect.x, y: rect.y, width: rect.width, height: rect.height },
          };
        });
    })()`);
    log(`BigSpy 搜索按钮候选：${JSON.stringify(searchButtons)}`);
  }
  let searchSubmitted = false;
  try {
    await clickTextElementAnyMode(api, ["搜索"]);
    await api.waitForExpression(
      `(document.body?.innerText || '').includes('今日搜索次数已用完') ||
       (document.body?.innerText || '').toLocaleLowerCase().includes(${JSON.stringify(title.toLocaleLowerCase())})`,
      BIGSPY_RESULT_TIMEOUT_MS,
      "BigSpy 搜索响应",
    );
    searchSubmitted = true;
  } catch {
    // Try the same form at the DOM level below.
  }
  if (!searchSubmitted) {
    debug("BigSpy 搜索按钮被浮层锁定，改为触发按钮自身的点击事件");
    const clicked = await api.evaluate<boolean>(`(() => {
      const clean = (s) => (s || '').replace(/\\s+/g, '').toLowerCase();
      const button = [...document.querySelectorAll('button')].find((el) => {
        const rect = el.getBoundingClientRect();
        return rect.width > 2 && rect.height > 2 && clean(el.innerText || el.textContent || '').includes('搜索');
      });
      if (!button) return false;
      button.click();
      return true;
    })()`);
    if (!clicked) {
      const submitted = await api.evaluate<boolean>(`(() => {
      const input = document.querySelector(${JSON.stringify(selector)});
      const form = input?.closest('form');
      if (!form) return false;
      form.requestSubmit();
      return true;
      })()`);
      if (!submitted) {
        await api.focusControl(selector);
        await api.action({ kind: "press", key: "Enter" });
      }
    }
  }
  await api.waitForExpression(
    `(document.body?.innerText || '').includes('今日搜索次数已用完') ||
     ((document.body?.innerText || '').toLocaleLowerCase().includes(${JSON.stringify(title.toLocaleLowerCase())}) &&
      (document.body?.innerText || '').includes('人气值'))`,
    BIGSPY_RESULT_TIMEOUT_MS,
    "BigSpy 搜索结果",
  );
  const quotaExhausted = (await api.bodyText()).includes("今日搜索次数已用完");
  if (quotaExhausted) {
    warn(`BigSpy 今日搜索次数已用完，跳过素材下载：${title}`);
    await dismissTopLevelPopup(api);
    throw new AppError(
      "BIGSPY_DAILY_SEARCH_LIMIT",
      `BigSpy 今日搜索次数已用完，跳过短剧“${title}”`,
    );
  }
  await api.waitForExpression(
    `(document.body?.innerText || '').includes(${JSON.stringify(title)}) && (document.body?.innerText || '').includes('人气值')`,
    BIGSPY_RESULT_TIMEOUT_MS,
    "BigSpy 搜索结果",
  ).catch(() => {
    if (!quotaExhausted) throw new Error("BigSpy 搜索结果未包含目标短剧");
  });
  return false;
}

interface BigSpyCard {
  index: number;
  title: string;
  popularityText: string;
  popularity: number;
  fingerprint: string;
}

function parseCompactNumber(value: string): number {
  const text = cleanText(value).replace(/,/g, "");
  let multiplier = 1;
  let numeric = text;
  if (text.includes("万")) {
    multiplier = 10000;
    numeric = text.replace("万", "");
  } else if (text.toLowerCase().includes("k")) {
    multiplier = 1000;
    numeric = text.replace(/k/gi, "");
  } else if (text.includes("亿")) {
    multiplier = 100000000;
    numeric = text.replace("亿", "");
  }
  const number = Number.parseFloat(numeric);
  return Number.isFinite(number) ? number * multiplier : 0;
}

async function extractBigSpyCards(
  api: PinchTabApi,
  targetTitle: string,
  allowUntargeted = false,
): Promise<BigSpyCard[]> {
  const cards = await api.evaluate<
    Array<{
      index: number;
      title: string;
      text: string;
      popularityText: string;
    }>
  >(`(() => {
    const clean = (s) => (s || '').replace(/\\s+/g, ' ').trim();
    const target = ${JSON.stringify(cleanText(targetTitle).toLocaleLowerCase())};
    return [...document.querySelectorAll('[data-testid="ad-list-grid"] article')]
      .map((article, index) => {
        const text = clean(article.innerText);
        const match = text.match(/人气值\\s*([0-9.,]+\\s*(?:万|亿|[kK])?)/);
        const matchesTarget = text.toLocaleLowerCase().includes(target);
        return {
          index,
          title: matchesTarget || ${allowUntargeted} ? ${JSON.stringify(cleanText(targetTitle))} : '',
          text,
          popularityText: match ? clean(match[1]) : '',
        };
      })
      .filter((item) => item.title && item.popularityText);
  })()`);
  return cards.map((item) => ({
    ...item,
    popularity: parseCompactNumber(item.popularityText),
    fingerprint: createHash("sha1")
      .update(`${item.text}|${item.popularityText}`)
      .digest("hex")
      .slice(0, 12),
  }));
}

async function resultPageFingerprint(api: PinchTabApi): Promise<string> {
  return api.evaluate<string>(
    `[...document.querySelectorAll('[data-testid="ad-list-grid"] article')].map((x) => x.innerText).join('|')`,
  );
}

async function clickResultsPageButton(api: PinchTabApi, direction: "next" | "prev"): Promise<boolean> {
  const selector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const direct = document.querySelector('.ant-pagination-${direction}:not(.ant-pagination-disabled) button');
    if (direct) return cssPath(direct);
    const candidates = [...document.querySelectorAll('button')].filter((el) => {
      const cls = String(el.className || '');
      const aria = (el.getAttribute('aria-label') || '').toLowerCase();
      const text = (el.innerText || '').trim();
      const disabled = el.disabled || el.getAttribute('aria-disabled') === 'true' || cls.includes('disabled');
      return !disabled && (
        cls.includes('${direction === "next" ? "right" : "left"}') ||
        aria.includes('${direction === "next" ? "next" : "previous"}') ||
        aria.includes('${direction === "next" ? "下一页" : "上一页"}')
      );
    });
    return candidates.length ? cssPath(candidates[0]) : null;
  })()`);
  if (!selector) return false;
  const before = await resultPageFingerprint(api);
  await api.humanClick(selector);
  await api.waitForExpression(
    `[...document.querySelectorAll('[data-testid="ad-list-grid"] article')].map((x) => x.innerText).join('|') !== ${JSON.stringify(before)}`,
    BIGSPY_RESULT_TIMEOUT_MS,
    `BigSpy ${direction === "next" ? "下一页" : "上一页"}`,
  );
  return true;
}

async function findHighestPopularityCreative(
  api: PinchTabApi,
  targetTitle: string,
  options: CliOptions,
  allowUntargeted = false,
): Promise<{ card: BigSpyCard; page: number }> {
  let best: { card: BigSpyCard; page: number } | undefined;
  let page = 1;
  let previousFingerprint = "";

  for (; page <= options.maxResultPages; page++) {
    const cards = await extractBigSpyCards(api, targetTitle, allowUntargeted);
    for (const card of cards) {
      if (!best || card.popularity > best.card.popularity) best = { card, page };
    }
    const fingerprint = await resultPageFingerprint(api);
    if (fingerprint === previousFingerprint) break;
    previousFingerprint = fingerprint;
    debug(`BigSpy 搜索结果第 ${page} 页：${cards.length} 条匹配，当前最高人气 ${best?.card.popularityText || "未找到"}`);
    if (page >= options.maxResultPages) break;
    if (!(await clickResultsPageButton(api, "next"))) break;
    await jitter(options, 0.7);
  }

  if (!best) {
    throw new AppError(
      "BIGSPY_NO_RESULTS",
      `BigSpy 未找到短剧“${targetTitle}”的带人气值搜索结果`,
    );
  }

  const currentPage = Math.min(page, options.maxResultPages);
  for (let cursor = currentPage; cursor > best.page; cursor--) {
    if (!(await clickResultsPageButton(api, "prev"))) break;
    await jitter(options, 0.5);
  }
  debug(`已选择人气最高素材：人气值 ${best.card.popularityText}`);
  return best;
}

async function openBigSpyCreative(
  api: PinchTabApi,
  card: BigSpyCard,
  options: CliOptions,
): Promise<void> {
  const selector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const normalize = (value) => (value || '').replace(/\\s+/g, ' ').trim();
    const popularity = normalize(${JSON.stringify(`人气值 ${card.popularityText}`)});
    const article = [...document.querySelectorAll('[data-testid="ad-list-grid"] article')]
      .find((item) => normalize(item.innerText).includes(popularity));
    if (!article) return null;
    const button = article.querySelector('button[aria-label="创意详情"], [aria-label="创意详情"]');
    return button ? cssPath(button) : null;
  })()`);
  if (!selector) {
    throw new AppError("BIGSPY_CREATIVE_BUTTON_NOT_FOUND", "BigSpy 首屏结果中找不到素材详情按钮");
  }
  if (process.env.PINCHTAB_DEBUG === "1") {
    const details = await api.evaluate<Record<string, unknown>>(`(() => {
      const normalize = (value) => (value || '').replace(/\\s+/g, ' ').trim();
      const popularity = normalize(${JSON.stringify(`人气值 ${card.popularityText}`)});
      const matches = [...document.querySelectorAll('[data-testid="ad-list-grid"] article')]
        .filter((item) => normalize(item.innerText).includes(popularity));
      return {
        popularity: ${JSON.stringify(card.popularityText)},
        matches: matches.length,
        selector: ${JSON.stringify(selector)},
        texts: matches.slice(0, 3).map((item) => normalize(item.innerText).slice(0, 160)),
      };
    })()`);
    debug(`BigSpy 目标卡片：${JSON.stringify(details)}`);
  }
  try {
    await api.clickCenter(selector);
    await api.waitForExpression(
      `[...document.querySelectorAll('*')].some((el) => (el.innerText || '').trim() === '创意详情')`,
      8000,
      "BigSpy 素材详情弹窗",
    );
  } catch {
    try {
      await api.humanClick(selector);
      await api.waitForExpression(
        `[...document.querySelectorAll('*')].some((el) => (el.innerText || '').trim() === '创意详情')`,
        8000,
        "BigSpy 素材详情弹窗",
      );
    } catch {
      const clicked = await api.evaluate<boolean>(`(() => {
        const normalize = (value) => (value || '').replace(/\\s+/g, ' ').trim();
        const popularity = normalize(${JSON.stringify(`人气值 ${card.popularityText}`)});
        const article = [...document.querySelectorAll('[data-testid="ad-list-grid"] article')]
          .find((item) => normalize(item.innerText).includes(popularity));
        const button = article?.querySelector('button[aria-label="创意详情"], [aria-label="创意详情"]');
        if (!button) return false;
        button.click();
        return true;
      })()`);
      if (!clicked) {
        throw new AppError("BIGSPY_CREATIVE_CLICK_FAILED", "BigSpy 素材详情按钮无法点击");
      }
    }
  }
  await api.waitForText("创意详情", BIGSPY_DETAIL_TIMEOUT_MS);
  await api.waitForExpression(
    `document.querySelectorAll('video').length > 0 || [...document.querySelectorAll('[role="button"]')].some((el) => (el.innerText || '').includes('下载素材'))`,
    BIGSPY_DETAIL_TIMEOUT_MS,
    "BigSpy 素材详情",
  );
}

async function extractBigSpyVideoUrl(api: PinchTabApi): Promise<string | null> {
  return api.evaluate<string | null>(`(() => {
    const videos = [...document.querySelectorAll('video')];
    const visible = videos.find((video) => {
      const rect = video.getBoundingClientRect();
      return rect.width > 50 && rect.height > 50;
    }) || videos[0];
    return visible?.currentSrc || visible?.src || visible?.querySelector('source')?.src || null;
  })()`);
}

async function closeBigSpyCreativeByMask(api: PinchTabApi): Promise<void> {
  for (let attempt = 0; attempt < 4; attempt++) {
    await api.action({ kind: "mouse-move", x: 100, y: 700 });
    await api.action({ kind: "mouse-down", button: "left" });
    await api.action({ kind: "mouse-up", button: "left" });
    await sleep(700);
    const closed = await api.evaluate<boolean>(`(() => {
      const videos = [...document.querySelectorAll('video')];
      return videos.every((video) => {
        const rect = video.getBoundingClientRect();
        return rect.width <= 20 || rect.height <= 20;
      });
    })()`).catch(() => false);
    if (closed) return;
  }
  throw new AppError(
    "BIGSPY_CREATIVE_CLOSE_FAILED",
    "点击 BigSpy 详情弹窗蒙层后仍未关闭",
  );
}

async function downloadHighestPopularityCreative(
  api: PinchTabApi,
  selection: DramaSelection,
  options: CliOptions,
): Promise<DownloadedCreative> {
  if (!(await api.url()).includes("/adspy/ad-library")) {
    throw new AppError("BIGSPY_NOT_READY", "BigSpy 尚未进入广告库页面");
  }
  const filePath = path.join(VIDEOS_DIR, `${safeFilename(selection.title)}.mp4`);
  if (await fileExists(filePath)) {
    const info = await stat(filePath);
    if (info.size > 1024) {
      debug(`复用已下载视频，跳过 BigSpy 搜索：${path.basename(filePath)}`);
      return {
        title: selection.title,
        popularity: 0,
        videoUrl: "",
        filePath,
        detailUrl: "",
      };
    }
  }

  const quotaExhausted = await applyBigSpyFilters(api, selection.title, options);
  const best = await findHighestPopularityCreative(
    api,
    selection.title,
    options,
    quotaExhausted,
  );
  await openBigSpyCreative(api, best.card, options);

  const videoUrl = await extractBigSpyVideoUrl(api);
  if (!videoUrl || !/^https?:\/\//i.test(videoUrl)) {
    throw new AppError("BIGSPY_VIDEO_NOT_FOUND", "BigSpy 素材详情中没有可下载的视频 URL");
  }

  log(`下载视频：${path.basename(filePath)}`);
  debug(`视频 CDN：${new URL(videoUrl).hostname}`);
  await api.download(videoUrl, filePath);
  const detailUrl = await api.url();
  await closeBigSpyCreativeByMask(api);
  await jitter(options);
  return {
    title: selection.title,
    popularity: best.card.popularity,
    videoUrl,
    filePath,
    detailUrl,
  };
}

async function downloadPopularityCreatives(
  api: PinchTabApi,
  selection: DramaSelection,
  options: CliOptions,
  videoCount: number,
): Promise<DownloadedCreative[]> {
  const filePaths = Array.from({ length: videoCount }, (_, index) =>
    path.join(
      VIDEOS_DIR,
      videoCount === 1
        ? `${safeFilename(selection.title)}.mp4`
        : `${safeFilename(selection.title)} (${index + 1}).mp4`,
    ),
  );
  const existing: DownloadedCreative[] = [];
  for (const filePath of filePaths) {
    if (await fileExists(filePath)) {
      const info = await stat(filePath);
      if (info.size > 1024) {
        existing.push({
          title: selection.title,
          popularity: 0,
          videoUrl: "",
          filePath,
          detailUrl: "",
        });
      }
    }
  }
  if (existing.length === videoCount) {
    debug(
      `复用 ${videoCount} 个已下载视频，跳过 BigSpy 搜索：${selection.title}`,
    );
    return existing;
  }

  if (!(await api.url()).includes("/adspy/ad-library")) {
    throw new AppError("BIGSPY_NOT_READY", "BigSpy 尚未进入广告库页面");
  }
  const quotaExhausted = await applyBigSpyFilters(api, selection.title, options);
  const cards = (await extractBigSpyCards(
    api,
    selection.title,
    quotaExhausted,
  ))
    .sort((left, right) => right.popularity - left.popularity)
    .filter(
      (card, index, list) =>
        list.findIndex((item) => item.fingerprint === card.fingerprint) === index,
    )
    .slice(0, videoCount);
  if (cards.length < videoCount) {
    warn(
      `[BIGSPY_INSUFFICIENT_CREATIVES] 短剧“${selection.title}”需要 ${videoCount} 个视频，BigSpy 第一页只找到 ${cards.length} 个，跳过该短剧`,
    );
    return [];
  }

  const result: DownloadedCreative[] = [];
  for (const [index, card] of cards.entries()) {
    const filePath = filePaths[index];
    if (await fileExists(filePath)) {
      const info = await stat(filePath);
      if (info.size > 1024) {
        result.push({
          title: selection.title,
          popularity: card.popularity,
          videoUrl: "",
          filePath,
          detailUrl: "",
        });
        continue;
      }
    }
    await openBigSpyCreative(api, card, options);
    const videoUrl = await extractBigSpyVideoUrl(api);
    if (!videoUrl || !/^https?:\/\//i.test(videoUrl)) {
      throw new AppError(
        "BIGSPY_VIDEO_NOT_FOUND",
        `短剧“${selection.title}”第 ${index + 1} 个素材没有视频 URL`,
      );
    }
    const detailUrl = await api.url();
    await api.download(videoUrl, filePath);
    log(`视频 ${index + 1}/${videoCount} 下载完成`);
    await closeBigSpyCreativeByMask(api);
    result.push({
      title: selection.title,
      popularity: card.popularity,
      videoUrl,
      filePath,
      detailUrl,
    });
    await jitter(options);
  }
  return result;
}

function creativeFilePaths(title: string, videoCount: number): string[] {
  return Array.from({ length: videoCount }, (_, index) =>
    path.join(
      VIDEOS_DIR,
      videoCount === 1
        ? `${safeFilename(title)}.mp4`
        : `${safeFilename(title)} (${index + 1}).mp4`,
    ),
  );
}

async function loadSourceResourceCache(): Promise<SourceResourceCacheFile> {
  if (!(await fileExists(SOURCE_RESOURCE_CACHE_PATH))) {
    return {
      version: 1,
      updatedAt: "",
      items: [],
    };
  }
  try {
    const raw = await readJson<Partial<SourceResourceCacheFile>>(SOURCE_RESOURCE_CACHE_PATH);
    return {
      version: 1,
      updatedAt: cleanText(raw.updatedAt),
      items: Array.isArray(raw.items) ? raw.items : [],
    };
  } catch (error) {
    warn(`资源缓存无法读取，将重新建立：${(error as Error).message}`);
    return {
      version: 1,
      updatedAt: "",
      items: [],
    };
  }
}

async function existingCreativesForSelection(
  selection: DramaSelection,
  videoCount: number,
  cachedCreatives: DownloadedCreative[] = [],
): Promise<DownloadedCreative[]> {
  const cachedByPath = new Map(
    cachedCreatives
      .filter((creative) => cleanText(creative.filePath))
      .map((creative) => [path.resolve(creative.filePath).toLocaleLowerCase(), creative]),
  );
  const result: DownloadedCreative[] = [];
  for (const filePath of creativeFilePaths(selection.title, videoCount)) {
    if (!(await fileExists(filePath))) continue;
    const info = await stat(filePath).catch(() => undefined);
    if (!info || info.size <= 1024) continue;
    const cached = cachedByPath.get(path.resolve(filePath).toLocaleLowerCase());
    result.push({
      title: selection.title,
      popularity:
        typeof cached?.popularity === "number" && Number.isFinite(cached.popularity)
          ? cached.popularity
          : 0,
      videoUrl: cleanText(cached?.videoUrl),
      filePath,
      detailUrl: cleanText(cached?.detailUrl),
    });
  }
  return result;
}

async function reusableSourceResources(
  cache: SourceResourceCacheFile,
  publishedTitles: string[],
  count: number,
  videoCount: number,
): Promise<Array<{ selection: DramaSelection; creatives: DownloadedCreative[] }>> {
  const publishedKeys = new Set(publishedTitles.map(normalizedTitle));
  const candidates: Array<{
    selection: DramaSelection;
    creatives: DownloadedCreative[];
    cachedAt: string;
    completeness: number;
  }> = [];
  const seen = new Set<string>();
  for (const item of cache.items) {
    const title = cleanText(item.selection?.title);
    const promotionText = cleanText(item.selection?.promotionText);
    const titleKey = normalizedTitle(title);
    if (
      !title ||
      !promotionText ||
      !titleKey ||
      publishedKeys.has(titleKey) ||
      seen.has(titleKey)
    ) {
      continue;
    }
    seen.add(titleKey);
    const selection: DramaSelection = {
      title,
      promotionText,
      promotionLink: cleanText(item.selection?.promotionLink),
      detailUrl: cleanText(item.selection?.detailUrl),
    };
    const creatives = await existingCreativesForSelection(
      selection,
      videoCount,
      Array.isArray(item.creatives) ? item.creatives : [],
    );
    candidates.push({
      selection,
      creatives,
      cachedAt: cleanText(item.cachedAt),
      completeness: creatives.length / videoCount,
    });
  }
  candidates.sort(
    (left, right) =>
      right.completeness - left.completeness ||
      right.cachedAt.localeCompare(left.cachedAt),
  );
  return candidates.slice(0, count).map(({ selection, creatives }) => ({
    selection,
    creatives,
  }));
}

async function saveSourceResourceCache(
  cache: SourceResourceCacheFile,
  resources: Array<{ selection: DramaSelection; creatives: DownloadedCreative[] }>,
): Promise<void> {
  const now = new Date().toISOString();
  const merged = new Map<string, CachedSourceResource>();
  for (const item of cache.items) {
    const title = cleanText(item.selection?.title);
    const key = normalizedTitle(title);
    if (!key || !cleanText(item.selection?.promotionText)) continue;
    merged.set(key, {
      selection: item.selection,
      creatives: Array.isArray(item.creatives) ? item.creatives : [],
      cachedAt: cleanText(item.cachedAt) || now,
    });
  }
  for (const resource of resources) {
    const titleKey = normalizedTitle(resource.selection.title);
    if (!titleKey || !cleanText(resource.selection.promotionText)) continue;
    merged.set(titleKey, {
      selection: resource.selection,
      creatives: resource.creatives,
      cachedAt: now,
    });
  }
  const items = [...merged.values()]
    .sort((left, right) => right.cachedAt.localeCompare(left.cachedAt))
    .slice(0, 50);
  await writeJsonAtomic(SOURCE_RESOURCE_CACHE_PATH, {
    version: 1,
    updatedAt: now,
    items,
  } satisfies SourceResourceCacheFile);
}

function shuffledHomepageDrafts(
  homepages: HomepageDraft[],
  count: number,
  excludedNames: Set<string> = new Set(),
): HomepageDraft[] {
  const unique = new Map<string, HomepageDraft>();
  for (const draft of homepages) {
    const name = cleanText(draft.name);
    const key = normalizedTitle(name);
    if (name && !excludedNames.has(key) && !unique.has(key)) {
      unique.set(key, {
        name,
        bio: cleanText(draft.bio || draft.sign),
        type: cleanText(draft.type),
        sign: cleanText(draft.sign),
      });
    }
  }
  const pool = [...unique.values()];
  if (pool.length < count) {
    throw new AppError(
      "HOMEPAGES_INSUFFICIENT",
      `homepages.json 至少需要 ${count} 个不重复且 name 非空的主页配置，当前只有 ${pool.length} 个`,
    );
  }
  for (let i = pool.length - 1; i > 0; i--) {
    const j = randomInt(0, i + 1);
    [pool[i], pool[j]] = [pool[j], pool[i]];
  }
  return pool.slice(0, count);
}

async function inspectFacebookHumanVerification(
  api: PinchTabApi,
): Promise<FacebookHumanVerificationState> {
  return api.evaluate<FacebookHumanVerificationState>(`(() => {
    const url = location.href;
    const pathname = location.pathname.toLocaleLowerCase();
    const text = (document.body?.innerText || '')
      .replace(/\\s+/g, ' ')
      .trim()
      .toLocaleLowerCase();
    const isVisible = (el) => {
      if (!el) return false;
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        Number(style.opacity || 1) > 0.05;
    };
    const inputs = [...document.querySelectorAll('input')].filter(isVisible);
    const twoFactorInput = inputs.find((el) => {
      const labels = [
        el.name,
        el.id,
        el.autocomplete,
        el.getAttribute('aria-label'),
        el.getAttribute('placeholder'),
      ].filter(Boolean).join(' ').toLocaleLowerCase();
      return el.name === 'approvals_code' ||
        el.autocomplete === 'one-time-code' ||
        labels.includes('验证码') ||
        labels.includes('authentication code') ||
        labels.includes('security code') ||
        labels.includes('one-time code');
    });
    const twoFactorRoute =
      pathname.includes('two_step_verification') ||
      pathname.includes('/checkpoint');
    const twoFactorPrompt = twoFactorRoute && [
      '前往你的身份验证应用',
      '身份验证应用',
      '双重验证',
      '两步验证',
      'two-factor authentication',
      'authentication app',
      'enter the code',
      'enter a code',
      'security code',
    ].some((marker) => text.includes(marker));
    const readyForTwoFactor = !!twoFactorInput || twoFactorPrompt;
    const visibleDialog = [...document.querySelectorAll(
      '[role="dialog"], [role="alertdialog"]'
    )].some(isVisible);

    const challengeFrames = [...document.querySelectorAll(
      'iframe#captcha-recaptcha, iframe[src*="recaptcha"], iframe[src*="arkose"], iframe[title*="reCAPTCHA"], iframe[title*="challenge"], iframe[title*="验证码"]'
    )].filter(isVisible);
    const frameText = challengeFrames
      .map((el) => (el.getAttribute('src') || '') + ' ' + (el.getAttribute('title') || ''))
      .join(' ')
      .toLocaleLowerCase();
    const challengeText = [
      "i'm not a robot",
      'im not a robot',
      'not a robot',
      'security check',
      'complete the security check',
      'confirm you are human',
      "confirm you're human",
      'enter the characters',
      'unusual activity',
      'verify your identity',
      'je ne suis pas un robot',
      'vérification de sécurité',
      'confirmez que vous êtes une personne',
      '我不是机器人',
      '请确认你是真人',
      '安全检查',
      '请输入图中的字符',
      '异常活动',
      '确认你的身份',
    ].some((marker) => text.includes(marker));
    const challengeRoute =
      pathname.includes('/checkpoint') ||
      pathname.includes('security_check') ||
      pathname.includes('/captcha') ||
      pathname.includes('two_step_verification');
    const challengeSurface =
      challengeRoute ||
      challengeFrames.length > 0 ||
      (challengeText &&
        (pathname.includes('/login') || pathname.includes('/recover') || visibleDialog));
    const inChallenge = !readyForTwoFactor &&
      challengeSurface;

    let kind = '安全检查';
    if (frameText.includes('arkose')) kind = 'Arkose 验证';
    else if (frameText.includes('recaptcha') || text.includes("i'm not a robot") ||
      text.includes('im not a robot') || text.includes('我不是机器人')) {
      kind = 'reCAPTCHA';
    } else if (pathname.includes('two_step_verification')) {
      kind = 'Facebook 身份验证';
    } else if (pathname.includes('/checkpoint')) {
      kind = '账户安全检查';
    }

    return {
      inChallenge,
      readyForTwoFactor,
      kind,
      url,
    };
  })()`);
}

async function waitForFacebookHumanVerification(
  api: PinchTabApi,
  label: string,
): Promise<boolean> {
  let state = await inspectFacebookHumanVerification(api);
  if (!state.inChallenge) return false;

  log(
    `${label}检测到 Facebook 人工校验（${state.kind}）。请在 60 秒内于当前有头浏览器完成验证。`,
  );
  const startedAt = Date.now();
  const deadline = startedAt + FACEBOOK_HUMAN_VERIFICATION_TIMEOUT_MS;
  let lastReminderAt = startedAt;

  for (;;) {
    await sleep(FACEBOOK_HUMAN_VERIFICATION_POLL_MS);
    try {
      state = await inspectFacebookHumanVerification(api);
      if (!state.inChallenge) {
        await sleep(800);
        const confirmation = await inspectFacebookHumanVerification(api);
        if (!confirmation.inChallenge) {
          log(
            `${label}人工校验已完成，继续处理（页面：${confirmation.url || state.url || "未知"}）`,
          );
          return true;
        }
        state = confirmation;
      }
    } catch (error) {
      if (process.env.PINCHTAB_DEBUG === "1") {
        warn(`${label}人工校验状态探测暂时失败，继续重试：${(error as Error).message}`);
      }
    }

    const now = Date.now();
    if (now >= deadline) {
      throw new AppError(
        "FACEBOOK_HUMAN_VERIFICATION_TIMEOUT",
        `${label}人工校验超过 60 秒未完成，已停止当前账号`,
        { kind: state.kind, url: state.url },
      );
    }
    if (now - lastReminderAt >= FACEBOOK_HUMAN_VERIFICATION_LOG_INTERVAL_MS) {
      const elapsedSeconds = Math.floor((now - startedAt) / 1000);
      log(
        `仍在等待 Facebook 人工校验（${state.kind}），已等待 ${elapsedSeconds} 秒，超过 60 秒将关闭当前 profile。`,
      );
      lastReminderAt = now;
    }
  }
}

async function waitForFacebookLoginCondition(
  api: PinchTabApi,
  expression: string,
  timeoutMs: number,
  label: string,
): Promise<void> {
  let deadline = Date.now() + timeoutMs;
  for (;;) {
    try {
      if (await waitForFacebookHumanVerification(api, label)) {
        deadline = Date.now() + timeoutMs;
      }
      const ready = await api.evaluate<boolean>(
        `(() => { try { return !!(${expression}); } catch { return false; } })()`,
      );
      if (ready) return;
    } catch (error) {
      if (
        error instanceof AppError &&
        error.code === "FACEBOOK_HUMAN_VERIFICATION_TIMEOUT"
      ) {
        throw error;
      }
      if (!isTransientPageContextError(error)) throw error;
      if (process.env.PINCHTAB_DEBUG === "1") {
        warn(`${label}页面跳转中，继续等待登录结果：${(error as Error).message}`);
      }
    }
    if (Date.now() >= deadline) {
      throw new AppError("WAIT_TIMEOUT", `等待超时：${label}`, await api.url().catch(() => ""));
    }
    await sleep(500);
  }
}

async function waitForFacebookManualTwoFactorCompletion(
  api: PinchTabApi,
  expression: string,
  label: string,
): Promise<void> {
  const startedAt = Date.now();
  const deadline = startedAt + FACEBOOK_HUMAN_VERIFICATION_TIMEOUT_MS;
  let lastReminderAt = startedAt;
  for (;;) {
    const state = await inspectFacebookHumanVerification(api);
    if (!state.inChallenge) {
      const ready = await api.evaluate<boolean>(
        `(() => { try { return !!(${expression}); } catch { return false; } })()`,
      );
      if (ready) return;
    }
    const now = Date.now();
    if (now >= deadline) {
      throw new AppError(
        "FACEBOOK_HUMAN_VERIFICATION_TIMEOUT",
        `${label}超过 60 秒未完成，已停止当前账号`,
      );
    }
    if (now - lastReminderAt >= FACEBOOK_HUMAN_VERIFICATION_LOG_INTERVAL_MS) {
      const elapsedSeconds = Math.floor((now - startedAt) / 1000);
      log(
        `仍在等待人工完成 Facebook 验证，已等待 ${elapsedSeconds} 秒，超过 60 秒将关闭当前 profile。`,
      );
      lastReminderAt = now;
    }
    await sleep(FACEBOOK_HUMAN_VERIFICATION_POLL_MS);
  }
}

async function waitForTwoFactorCodeFromPageText(
  api: PinchTabApi,
  triggerSelector: string,
): Promise<string> {
  const startedAt = Date.now();
  let lastReminderAt = startedAt;
  let lastTriggerAt = startedAt;
  let triggerAttempt = 0;

  log("等待 2FA 工具生成 6 位验证码，检测到后会自动填入 Facebook");
  for (;;) {
    try {
      await dismissTwoFactorPopups(api);
      const snapshot = await api.evaluate<{ code: string | null; text: string }>(`(() => {
        const text = document.body?.innerText || '';
        const code = text.match(/\\b\\d{6}\\b/)?.[0] ||
          text.match(/\\b(\d{3})\\s+(\d{3})\\b/)?.slice(1).join('') ||
          null;
        return { code, text };
      })()`);

      if (snapshot.code) {
        log("已检测到 2FA 验证码，继续 Facebook 登录");
        return snapshot.code;
      }
    } catch (error) {
      if (process.env.PINCHTAB_DEBUG === "1") {
        warn(`2FA 验证码状态探测暂时失败，继续重试：${(error as Error).message}`);
      }
    }

    const now = Date.now();
    if (now - lastReminderAt >= FACEBOOK_HUMAN_VERIFICATION_LOG_INTERVAL_MS) {
      const elapsedSeconds = Math.floor((now - startedAt) / 1000);
      log(
        `仍在等待 2FA 验证码，已等待 ${elapsedSeconds} 秒。脚本会继续轮询，不会因页面延迟退出。`,
      );
      lastReminderAt = now;
    }
    await sleep(FACEBOOK_HUMAN_VERIFICATION_POLL_MS);
  }
}

async function waitForTwoFactorCode(
  api: PinchTabApi,
  triggerSelector: string,
): Promise<string> {
  const startedAt = Date.now();
  let lastReminderAt = startedAt;
  let lastTriggerAt = startedAt;
  let triggerAttempt = 0;

  log("等待 2FA 工具结果区域生成 6 位验证码");
  for (;;) {
    try {
      await dismissTwoFactorPopups(api);
      const code = await api.evaluate<string | null>(`(() => {
        const visible = (el) => {
          if (!el) return false;
          const rect = el.getBoundingClientRect();
          const style = getComputedStyle(el);
          return rect.width > 1 && rect.height > 1 &&
            style.display !== 'none' && style.visibility !== 'hidden';
        };
        const node = [...document.querySelectorAll('.the-code, .code-main')].find(visible);
        const digits = String(node?.innerText || '').replace(/\\D/g, '');
        return digits.length === 6 ? digits : null;
      })()`);
      if (code) {
        log("已从 2FA 结果区域获取验证码，继续 Facebook 登录");
        return code;
      }

      if (Date.now() - lastTriggerAt >= 10_000) {
        const mode = ["dom", "dispatch", undefined][triggerAttempt % 3];
        triggerAttempt++;
        await api.action({
          kind: "click",
          selector: triggerSelector,
          ...(mode ? { mode } : { humanize: true }),
        }).catch(() => undefined);
        lastTriggerAt = Date.now();
      }
    } catch (error) {
      if (process.env.PINCHTAB_DEBUG === "1") {
        warn(`2FA 验证码结果探测暂时失败，继续重试：${(error as Error).message}`);
      }
    }

    const now = Date.now();
    if (now - lastReminderAt >= FACEBOOK_HUMAN_VERIFICATION_LOG_INTERVAL_MS) {
      const elapsedSeconds = Math.floor((now - startedAt) / 1000);
      log(
        `仍在等待 2FA 结果，已等待 ${elapsedSeconds} 秒。脚本会继续轮询并重试获取，不会因页面延迟退出。`,
      );
      lastReminderAt = now;
    }
    await sleep(FACEBOOK_HUMAN_VERIFICATION_POLL_MS);
  }
}

async function ensureFacebookLogin(
  api: PinchTabApi,
  account: FacebookAccount,
  options: CliOptions,
): Promise<void> {
  await api.navigate(FACEBOOK_HOME_URL);
  await waitForFacebookLoginCondition(
    api,
    `document.readyState === 'complete' && (
      !!document.querySelector('input[name="email"]') ||
      !!document.querySelector('[aria-label="Account, your profile"]')
    )`,
    60000,
    "Facebook 首页登录状态",
  );

  const loginState = await api.evaluate<{ needsLogin: boolean; signedIn: boolean }>(`(() => ({
    needsLogin: !!document.querySelector('input[name="email"]') &&
      !document.querySelector('[aria-label="Account, your profile"]'),
    signedIn: !location.pathname.includes('/login') &&
      !location.pathname.includes('two_step_verification') &&
      !location.pathname.includes('/checkpoint') &&
      !!document.querySelector('[aria-label="Account, your profile"]')
  }))()`);
  if (loginState.signedIn && !loginState.needsLogin) {
    log("账号登录成功");
    return;
  }
  if (!loginState.needsLogin) {
    throw new AppError(
      "FACEBOOK_LOGIN_STATE_UNKNOWN",
      "无法确认 Facebook 登录状态：页面既没有登录表单，也没有登录后的导航栏",
    );
  }

  if (!(await api.url()).includes("/login")) {
    await api.navigate("https://www.facebook.com/login");
    await api.waitForExpression(
      `document.readyState === 'complete' &&
       !!document.querySelector('input[name="email"]') &&
       !!document.querySelector('input[name="pass"]')`,
      FACEBOOK_AUTH_TIMEOUT_MS,
      "Facebook 标准登录表单",
    );
  }
  log("账号未登录，开始登录");
  await api.fillVerified('input[name="email"]', account.username, "Facebook 邮箱");
  await jitter(options, 0.4);
  await api.fillVerified('input[name="pass"]', account.password, "Facebook 密码");
  await jitter(options, 0.5);
  await api.waitForExpression(
    `!!document.querySelector('input[name="pass"]')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook 登录表单",
  );
  const submitSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const password = document.querySelector('input[name="pass"]');
    const form = password?.closest('form');
    const scope = form || document;
    const candidates = [...scope.querySelectorAll(
      'button, [role="button"], input[type="submit"]'
    )].filter((el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 2 && rect.height > 2 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        !el.disabled && el.getAttribute('aria-disabled') !== 'true';
    });
    const explicitSubmit = candidates.find((el) =>
      el.matches('button[type="submit"], input[type="submit"], button[name="login"]'),
    );
    const namedLogin = candidates.find((el) =>
      /^(登录|log ?in|se connecter|anmelden)$/i.test(
        (el.innerText || el.value || el.getAttribute('aria-label') || '').trim(),
      ),
    );
    const button = explicitSubmit || namedLogin;
    return button ? cssPath(button) : null;
  })()`);
  if (submitSelector) {
    await api.action({ kind: "click", selector: submitSelector, mode: "dom" });
  } else {
    await api.focusControl('input[name="pass"]');
    await api.action({ kind: "press", key: "Enter" });
  }
  await sleep(1_000);
  await waitForFacebookHumanVerification(api, "Facebook 登录提交");
  if (
    !(await api.evaluate<boolean>(
      `location.pathname.includes('two_step_verification') || !document.querySelector('input[name="pass"]')`,
    ))
  ) {
    await api.action({ kind: "press", key: "Enter" });
    await waitForFacebookLoginCondition(
      api,
      `location.pathname.includes('two_step_verification') || !document.querySelector('input[name="pass"]')`,
      FACEBOOK_AUTH_TIMEOUT_MS,
      "Facebook 登录提交",
    );
  }

  await waitForFacebookLoginCondition(
    api,
    `location.pathname.includes('two_step_verification') || !document.querySelector('input[name="pass"]')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook 登录响应",
  );

  const twoFactorState = await inspectFacebookHumanVerification(api);
  if (
    twoFactorState.readyForTwoFactor ||
    (await api.url()).includes("two_step_verification")
  ) {
    log("Facebook 要求双重验证");
    const captchaFrame = await api.evaluate<{
      x: number;
      y: number;
      width: number;
      height: number;
    } | null>(`(() => {
      const frame = document.querySelector('iframe#captcha-recaptcha');
      if (!frame) return null;
      const rect = frame.getBoundingClientRect();
      return { x: rect.x, y: rect.y, width: rect.width, height: rect.height };
    })()`);
    if (captchaFrame) {
      const checkboxX = captchaFrame.x + 22;
      const checkboxY = captchaFrame.y + 38;
      log("点击 Facebook reCAPTCHA 的“我不是机器人”复选框");
      await api.action({ kind: "mouse-move", x: checkboxX, y: checkboxY });
      await api.action({ kind: "mouse-down", button: "left" });
      await api.action({ kind: "mouse-up", button: "left" });
      await waitForFacebookHumanVerification(api, "Facebook 图片验证");
    }
    const robotButton = await findVisibleClickableByText(api, [
      "我不是机器人",
      "I'm not a robot",
      "Im not a robot",
    ]).catch(() => null);
    if (robotButton) {
      log("点击 Facebook“我不是机器人”验证");
      await clickAndWaitForCondition(
        api,
        robotButton.selector,
        `!!document.querySelector('input[aria-label*="验证码"], input[name="approvals_code"], input[autocomplete="one-time-code"]') ||
         (document.body?.innerText || '').includes('前往你的身份验证应用') ||
         !location.pathname.includes('two_step_verification')`,
        15_000,
      ).catch(() => undefined);
      await waitForFacebookHumanVerification(api, "Facebook 登录前验证");
      await jitter(options, 0.6);
    }

    const suppliedCode = cleanText(account["2fa"] || "");
    let code = "";
    if (/^\d{6}$/.test(suppliedCode)) {
      code = suppliedCode;
    } else {
      const secret = cleanText(
        account.twoFactorSecret || account.otpSecret || account["2fa"] || "",
      );
      if (secret) {
        try {
          code = await generateLocalTotp(secret);
          log("2FA 验证码已在本地生成");
        } catch (error) {
          throw new AppError(
            "FACEBOOK_2FA_TOTP_INVALID",
            `账号 ${account.username} 的 TOTP 配置无效：${(error as Error).message}`,
          );
        }
      }
    }

    if (!code) {
      if (!options.manualLogin) {
        throw new AppError(
          "FACEBOOK_2FA_SECRET_MISSING",
          "Facebook 要求 2FA，但账号未配置有效 6 位验证码或 TOTP 密钥。请在 accounts.json 填写 twoFactorSecret（或 2fa）后重试。",
        );
      }
      warn("未配置 TOTP 密钥，等待人工完成 Facebook 验证");
      await waitForFacebookManualTwoFactorCompletion(
        api,
        `!location.pathname.includes('two_step_verification')`,
        "人工完成 Facebook 双重验证",
      );
      log("Facebook 人工验证已完成");
      return;
    }

    const codeSelector =
      (await findControlSelector(api, ["Code", "验证码", "code"], "input").catch(() => null)) ||
      (await api.evaluate<string | null>(`(() => {
        ${cssPathFunction()}
        const visible = (el) => {
          const rect = el.getBoundingClientRect();
          const style = getComputedStyle(el);
          return rect.width > 1 && rect.height > 1 &&
            style.display !== 'none' && style.visibility !== 'hidden' && !el.disabled;
        };
        const form = [...document.querySelectorAll('form')]
          .find((item) => /enter the 6-digit code|验证码/i.test(item.innerText || ''));
        if (!form) return null;
        const input = [...form.querySelectorAll('input')]
          .find((el) => visible(el) && !['hidden', 'submit', 'button'].includes(el.type));
        return input ? cssPath(input) : null;
      })()`));
    if (!codeSelector) {
      throw new AppError(
        "FACEBOOK_2FA_INPUT_NOT_FOUND",
        "Facebook 2FA 页面找不到验证码输入框",
        await api.url().catch(() => ""),
      );
    }
    await api.fillVerified(codeSelector, code, "Facebook 2FA 验证码");
    log("Facebook 2FA 验证码已填入");
    await jitter(options, 0.5);
    if (!(await api.clickInteractiveName(["Continuer", "Continue", "继续"], ["button"]))) {
      const continueButton = await findVisibleClickableByText(api, ["继续", "Continue"]);
      if (!continueButton) {
        throw new AppError("FACEBOOK_2FA_CONTINUE_NOT_FOUND", "Facebook 2FA 页找不到继续按钮");
      }
      await api.humanClick(continueButton.selector);
    }
    await waitForFacebookLoginCondition(
      api,
      `!location.pathname.includes('two_step_verification')`,
      FACEBOOK_AUTH_TIMEOUT_MS,
      "Facebook 2FA 提交",
    );
  }

  await handleFacebookPostLoginInterstitials(api, options);
  await waitForFacebookLoginCondition(
    api,
    `!location.pathname.includes('two_step_verification') &&
     !location.pathname.includes('/login') &&
     !location.pathname.includes('/checkpoint') &&
     !location.pathname.includes('/privacy/consent')`,
      FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook 登录完成",
  );
  log("账号登录成功");
}

async function handleFacebookPostLoginInterstitials(
  api: PinchTabApi,
  options: CliOptions,
): Promise<void> {
  for (let step = 0; step < 10; step++) {
    const url = await api.url();
    if ((await inspectFacebookHumanVerification(api)).inChallenge) {
      await waitForFacebookHumanVerification(api, "Facebook 登录后安全检查");
      continue;
    }
    const text = await api.bodyText();
    const lower = text.toLocaleLowerCase();

    if (
      /comportement automatisé|automated behavior|automated behaviour/i.test(text) &&
      /\b(Ignorer|Ignore)\b/i.test(text)
    ) {
      log("关闭 Facebook 自动化行为提示");
      const clicked = await api.clickInteractiveName(["Ignorer", "Ignore"], ["button"]);
      if (!clicked) await clickAnyVisibleTextCenter(api, ["Ignorer", "Ignore"]);
      await sleep(1500);
      continue;
    }

    if (url.includes("/privacy/consent")) {
      if (/Démarrer|Get started/i.test(text)) {
        log("打开 Facebook 隐私选择");
        const clicked = await api.clickInteractiveName(["Démarrer", "Get started"], ["button"]);
        if (!clicked) await clickAnyVisibleTextCenter(api, ["Démarrer", "Get started"]);
        await sleep(1200);
        continue;
      }

      if (
        /Utiliser sans paiement avec des publicités|Use without paying with ads/i.test(text) &&
        /Continuer|Continue/i.test(text)
      ) {
        log("选择无订阅的广告支持模式");
        await api.clickInteractiveName(
          ["Utiliser sans paiement avec des publicités", "Use without paying with ads"],
          ["button", "radio"],
        );
        await clickAnyVisibleTextCenter(api, ["Utiliser sans paiement avec des publicités", "Use without paying with ads"]);
        await sleep(500);
        const clicked = await api.clickInteractiveName(["Continuer", "Continue"], ["button"]);
        if (!clicked) {
          const fallback = await findVisibleClickableByText(api, ["Continuer", "Continue"]);
          if (fallback) await api.humanClick(fallback.selector);
        }
        await sleep(1500);
        continue;
      }

      if (/Accepter|Accept/i.test(text) && /données|data/i.test(text)) {
        log("确认 Facebook 广告支持模式");
        const clicked = await api.clickInteractiveName(["Accepter", "Accept"], ["button"]);
        if (!clicked) await clickAnyVisibleTextCenter(api, ["Accepter", "Accept"]);
        await sleep(1500);
        continue;
      }

      if (/expérience publicitaire|ad experience/i.test(text) && /\bOK\b/i.test(text)) {
        log("完成 Facebook 广告偏好提示");
        const clicked = await api.clickInteractiveName(["OK"], ["button"]);
        if (!clicked) await clickAnyVisibleTextCenter(api, ["OK"]);
        await sleep(1500);
        continue;
      }
    }

    if (
      !url.includes("/checkpoint/") &&
      !url.includes("/privacy/consent") &&
      (await api.evaluate<boolean>(`!!document.querySelector('[role="navigation"]')`))
    ) {
      return;
    }
    await sleep(800);
  }
}

async function discoverFacebookPages(
  api: PinchTabApi,
  options: CliOptions,
): Promise<FacebookPage[]> {
  await api.navigate(FACEBOOK_PAGES_URL);
  await api.waitForExpression(
    `document.readyState === 'complete'`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook Your Pages 管理页",
  );
  await ensureFacebookYourPagesOpen(api, options, { allowEmpty: true });
  await jitter(options, 1);

  const managedPages = await api.evaluate<FacebookPage[]>(`(() => {
    const clean = (s) => (s || '').replace(/\\s+/g, ' ').trim();
    const isPageHref = (href) => {
      const parsed = new URL(href, location.href);
      if (/^\\/profile\\.php$/i.test(parsed.pathname) && /^\\d+$/.test(parsed.searchParams.get('id') || '')) return true;
      return /^\\/pages\\/(?!create\\/?$|creation\\/?$)[^/]+\\/?$/i.test(parsed.pathname);
    };
    const out = new Map();
    const createPostButtons = [...document.querySelectorAll('a, button, [role="button"]')]
      .filter((el) => /^create post$/i.test(clean(el.innerText || el.getAttribute('aria-label'))));
    for (const button of createPostButtons) {
      let card = button.parentElement;
      for (let depth = 0; depth < 9 && card; depth++, card = card.parentElement) {
        const anchors = [...card.querySelectorAll('a[href]')].filter((anchor) => {
          const name = clean(anchor.innerText || anchor.getAttribute('aria-label') || '');
          return name && name.length <= 120 &&
            !/^(create post|promote|messages|notifications|more|edit notification settings)$/i.test(name) &&
            !/^profile picture for /i.test(name) &&
            isPageHref(anchor.href);
        });
        if (!anchors.length) continue;
        for (const anchor of anchors) {
          const absolute = anchor.href.split('#')[0];
          const name = clean(anchor.innerText || anchor.getAttribute('aria-label'));
          const match = absolute.match(/[?&]id=(\\d+)/);
          const id = match?.[1] || absolute;
          const nameKey = name.toLocaleLowerCase();
          if (out.has(id) || [...out.values()].some((page) => page.name.toLocaleLowerCase() === nameKey)) continue;
          out.set(id, { id: String(id), name, url: absolute });
        }
        break;
      }
    }
    return [...out.values()];
  })()`);
  if (managedPages.length) return managedPages;

  warn("Pages 卡片中未解析到主页，回退扫描主页链接");
  return api.evaluate<FacebookPage[]>(`(() => {
    const clean = (s) => (s || '').replace(/\\s+/g, ' ').trim();
    const isPageHref = (href) => {
      const parsed = new URL(href, location.href);
      if (/^\\/profile\\.php$/i.test(parsed.pathname) && /^\\d+$/.test(parsed.searchParams.get('id') || '')) return true;
      return /^\\/pages\\/(?!create\\/?$|creation\\/?$)[^/]+\\/?$/i.test(parsed.pathname);
    };
    const out = new Map();
    for (const anchor of document.querySelectorAll('a[href]')) {
      if (!isPageHref(anchor.href)) continue;
      const name = clean(anchor.innerText || anchor.getAttribute('aria-label'));
      if (!name || name.length > 120) continue;
      const absolute = anchor.href.split('#')[0];
      const id = absolute.match(/[?&]id=(\\d+)/)?.[1] || absolute;
      if (!out.has(id)) out.set(id, { id: String(id), name, url: absolute });
    }
    return [...out.values()];
  })()`);
}

async function markFacebookImageInput(
  api: PinchTabApi,
  labels: string[],
  marker: string,
): Promise<string | null> {
  return api.evaluate<string | null>(`(() => {
    const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim().toLocaleLowerCase();
    const wanted = ${JSON.stringify(labels)}.map(clean);
    const input = [...document.querySelectorAll('input[type="file"]')].find((el) => {
      if (el.hasAttribute('data-facebook-upload-target')) return false;
      const holder = el.closest('label, div');
      const text = clean(
        (holder?.innerText || '') + ' ' +
        (el.getAttribute('aria-label') || '') + ' ' +
        (el.getAttribute('title') || '')
      );
      return wanted.some((label) => text.includes(label));
    });
    if (!input) return null;
    input.setAttribute('data-facebook-upload-target', ${JSON.stringify(marker)});
    return '[data-facebook-upload-target="${marker}"]';
  })()`);
}

async function clickFacebookControlAllowNavigation(
  api: PinchTabApi,
  names: string[],
  roles?: string[],
): Promise<boolean> {
  try {
    if (await api.clickInteractiveName(names, roles)) return true;
  } catch (error) {
    if (error instanceof PinchTabHttpError && error.status === 409) return true;
    throw error;
  }
  return false;
}

async function openFacebookSeeAllProfiles(api: PinchTabApi): Promise<void> {
  await api.navigate("https://www.facebook.com/");
  await api.waitForExpression(
    `document.readyState === 'complete' && !!document.querySelector('[aria-label="Account, your profile"]')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook 首页头像菜单",
  );
  const accountSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const el = document.querySelector('[aria-label="Account, your profile"]');
    return el ? cssPath(el) : null;
  })()`);
  if (!accountSelector) {
    throw new AppError("FACEBOOK_ACCOUNT_MENU_NOT_FOUND", "Facebook 找不到头像菜单");
  }

  for (let attempt = 1; attempt <= 3; attempt++) {
    if (attempt > 1) {
      await api.action({ kind: "press", key: "Escape" }).catch(() => undefined);
      await api.action({ kind: "press", key: "Escape" }).catch(() => undefined);
      await sleep(800);
    }
    await api.humanClick(accountSelector).catch(() => undefined);
    await sleep(1200);
    let accountMenuOpen = await api.evaluate<boolean>(
      `/See all profiles|Voir tous les profils|查看所有个人主页/i.test(document.body?.innerText || '')`,
    ).catch(() => false);
    if (!accountMenuOpen) {
      await api.action({ kind: "click", selector: accountSelector, mode: "dom" });
      await sleep(1200);
      accountMenuOpen = await api.evaluate<boolean>(
        `/See all profiles|Voir tous les profils|查看所有个人主页/i.test(document.body?.innerText || '')`,
      ).catch(() => false);
    }
    if (!accountMenuOpen) continue;

    // The menu can expose accessibility text while the visual list is still
    // rendering as skeletons. Give React and the account query time to finish.
    await api.waitForNetworkIdle(10000);
    await api.waitForExpression(
      `(() => {
        const visible = (el) => {
          const rect = el.getBoundingClientRect();
          const style = getComputedStyle(el);
          return rect.width > 1 && rect.height > 1 &&
            style.display !== 'none' && style.visibility !== 'hidden';
        };
        return [...document.querySelectorAll('button, [role="button"]')].some(
          (el) => visible(el) &&
            /^(See all profiles|Voir tous les profils|查看所有个人主页)$/i.test(
              (el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim()
            )
        );
      })()`,
      10_000,
      "Facebook See all profiles 可点击",
    ).catch(() => undefined);
    const seeAllNode = (await api.interactiveNodes()).find(
      (node) =>
        node.role === "button" &&
        /^(See all profiles|Voir tous les profils|查看所有个人主页)$/i.test(cleanText(node.name)),
    );
    if (!seeAllNode) continue;
    try {
      await api.action({ kind: "click", ref: seeAllNode.ref, humanize: true });
    } catch (error) {
      if (!(error instanceof PinchTabHttpError) || error.status !== 409) throw error;
    }
    await sleep(2000);
    const alreadyOpened = await api.evaluate<boolean>(
      `/Select profile|Sélectionner un profil|选择个人主页/i.test(document.body?.innerText || '')`,
    ).catch(() => false);
    if (!alreadyOpened) {
      const point = await api.evaluate<{ x: number; y: number } | null>(`(() => {
        const el = [...document.querySelectorAll('button, [role="button"]')].find((item) =>
          /^(See all profiles|Voir tous les profils|查看所有个人主页)$/i.test(
            (item.innerText || item.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim()
          )
        );
        if (!el) return null;
        const rect = el.getBoundingClientRect();
        return { x: rect.left + rect.width / 2, y: rect.top + rect.height / 2 };
      })()`);
      if (point) {
        await api.action({ kind: "mouse-move", x: point.x, y: point.y });
        await api.action({ kind: "mouse-down", button: "left" });
        await api.action({ kind: "mouse-up", button: "left" });
      }
    }
    try {
      await api.waitForExpression(
        `/Select profile|Sélectionner un profil|选择个人主页/i.test(document.body?.innerText || '')`,
        12000,
        "Facebook See all profiles 二级菜单",
      );
      debug(`Facebook See all profiles 已打开（第 ${attempt} 次）`);
      return;
    } catch {
      // Retry with a freshly opened account menu.
    }
    debug(`Facebook See all profiles 二级菜单未出现，重开菜单重试（${attempt}/3）`);
  }
  throw new AppError(
    "FACEBOOK_SEE_ALL_PROFILES_TIMEOUT",
    "Facebook See all profiles 二级菜单连续三次未出现",
  );
}

async function ensureFacebookYourPagesOpen(
  api: PinchTabApi,
  options: CliOptions,
  settings: { allowEmpty?: boolean } = {},
): Promise<void> {
  const inspectPageList = () =>
    api.evaluate<{
      hasCreatePost: boolean;
      hasPageLink: boolean;
      hasManageHeading: boolean;
      loading: boolean;
    }>(`(() => {
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      };
      const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
      const controls = [...document.querySelectorAll('a, button, [role="button"]')];
      const hasCreatePost = controls.some(
        (el) => /^create post$/i.test(
          clean(el.innerText || el.getAttribute('aria-label')),
        ),
      );
      const hasPageLink = [...document.querySelectorAll('a[href]')].some((el) => {
        const href = el.href || '';
        return /\\/profile\\.php\\?id=\\d+/i.test(href) ||
          /\\/pages\\/(?!create\\/?$|creation\\/?$)[^/]+\\/?$/i.test(new URL(href, location.href).pathname);
      });
      const hasManageHeading = [...document.querySelectorAll('*')].some(
        (el) => visible(el) && /^(Pages you manage|Pages que vous gérez|你管理的主页)$/i.test(
          clean(el.innerText),
        ),
      );
      const loading = [
        ...document.querySelectorAll(
          '[aria-busy="true"], [role="progressbar"], [class*="skeleton"], [class*="Skeleton"]',
        ),
      ].some(visible) ||
        /^(loading|chargement|加载中)/i.test(clean(document.body?.innerText || ''));
      return { hasCreatePost, hasPageLink, hasManageHeading, loading };
    })()`).catch(() => ({
      hasCreatePost: false,
      hasPageLink: false,
      hasManageHeading: false,
      loading: false,
    }));

  let pageListState = await inspectPageList();
  if (pageListState.hasCreatePost || pageListState.hasPageLink) {
    if (settings.allowEmpty || pageListState.hasCreatePost) return;
  }
  const yourPages = await findVisibleClickableByText(api, ["Your Pages", "Vos Pages", "你的主页"]);
  if (yourPages) {
    await api.humanClick(yourPages.selector).catch((error) => {
      if (!(error instanceof PinchTabHttpError) || error.status !== 409) throw error;
    });
    await api.waitForNetworkIdle(15000);
    await jitter(options, 0.8);
  }
  pageListState = await inspectPageList();
  if (!pageListState.hasCreatePost && !pageListState.hasPageLink) {
    warn("Pages 左侧 Your Pages 未展开，改用 your_pages 分类地址");
    await api.navigate(FACEBOOK_PAGES_URL);
  }
  if (settings.allowEmpty) {
    const startedAt = Date.now();
    let emptySince: number | undefined;
    while (Date.now() - startedAt < 20_000) {
      pageListState = await inspectPageList();
      if (pageListState.hasCreatePost || pageListState.hasPageLink) return;
      if (pageListState.hasManageHeading && !pageListState.loading) {
        emptySince ??= Date.now();
        if (Date.now() - emptySince >= 8_000) {
          log("Facebook Pages 使用新版空列表界面，当前账号暂无可管理主页");
          return;
        }
      } else {
        emptySince = undefined;
      }
      await sleep(500);
    }
  }
  await api.waitForExpression(
    `[...document.querySelectorAll('a, button, [role="button"]')].some((el) =>
      /^create post$/i.test((el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim())
    )`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook 已管理主页列表",
  );
  await jitter(options, 0.8);
}

async function openFacebookProfileMenu(
  api: PinchTabApi,
  settings: { doubleOpen?: boolean } = {},
): Promise<void> {
  await api.navigate("https://www.facebook.com/");
  await api.waitForExpression(
    `document.readyState === 'complete' && !!document.querySelector('[aria-label="Account, your profile"]')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook 头像菜单",
  );
  const accountSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const el = document.querySelector('[aria-label="Account, your profile"]');
    return el ? cssPath(el) : null;
  })()`);
  if (!accountSelector) {
    throw new AppError("FACEBOOK_ACCOUNT_MENU_NOT_FOUND", "Facebook 找不到头像菜单");
  }

  const menuVisibleExpression = `(() => {
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        rect.bottom > 0 && rect.top < innerHeight &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        Number(style.opacity || 1) > 0.05;
    };
    const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
    return [...document.querySelectorAll('button, [role="button"], a')].some((el) => {
      if (!visible(el)) return false;
      const name = clean(el.innerText || el.getAttribute('aria-label'));
      return /^Switch to /i.test(name) ||
        /^(See all profiles|Voir tous les profils|查看所有个人主页)$/i.test(name) ||
        /^(Settings & privacy|Paramètres et confidentialité|设置和隐私)$/i.test(name);
    });
  })()`;
  const menuVisible = () => api.evaluate<boolean>(menuVisibleExpression).catch(() => false);

  if (await menuVisible()) {
    await api.action({ kind: "press", key: "Escape" }).catch(() => undefined);
    for (let poll = 0; poll < 8 && (await menuVisible()); poll++) {
      await sleep(300);
    }
  }

  for (let attempt = 0; attempt < 3; attempt++) {
    if (attempt > 0) {
      await api.action({ kind: "press", key: "Escape" }).catch(() => undefined);
      await sleep(500);
    }
    await api.clickCenter(accountSelector).catch(() => undefined);
    for (let firstPoll = 0; firstPoll < 24; firstPoll++) {
      await sleep(250);
      if (await menuVisible()) {
        debug("头像菜单第一次点击后已正常展开");
        return;
      }
    }

    debug("头像菜单第一次点击未展开，立即执行第二次点击");
    const secondClicked = await api.evaluate<boolean>(`(() => {
      const el = document.querySelector('[aria-label="Account, your profile"]');
      if (!el) return false;
      el.scrollIntoView({ block: 'center', inline: 'center', behavior: 'instant' });
      el.click();
      return true;
    })()`).catch(() => false);
    if (!secondClicked) {
      await api.dispatchPointerClick(accountSelector).catch(async () => {
        await api.action({
          kind: "click",
          selector: accountSelector,
          mode: "dom",
        }).catch(() => undefined);
      });
    }
    for (let secondPoll = 0; secondPoll < 24; secondPoll++) {
      await sleep(500);
      if (await menuVisible()) {
        debug("头像菜单第二次点击已完成，读取最新身份列表");
        return;
      }
    }
    debug("头像菜单第二次点击后仍未展开，重试");
  }
  throw new AppError(
    "FACEBOOK_PROFILE_MENU_NOT_FOUND",
    "Facebook 头像菜单连续三次未能正常展开",
  );
}

async function selectFacebookProfileInSwitcher(
  api: PinchTabApi,
  targetName: string,
): Promise<void> {
  const directSwitchPoint = await api.evaluate<{ x: number; y: number } | null>(`(() => {
    const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const wanted = clean(${JSON.stringify(targetName)}).toLocaleLowerCase();
    const button = [...document.querySelectorAll('button, [role="button"]')].find((el) => {
      if (!visible(el)) return false;
      const name = clean(el.innerText || el.getAttribute('aria-label'));
      return /^Switch to /i.test(name) &&
        name.replace(/^Switch to\\s+/i, '').toLocaleLowerCase() === wanted;
    });
    if (!button) return null;
    const rect = button.getBoundingClientRect();
    return { x: rect.left + rect.width / 2, y: rect.top + rect.height / 2 };
  })()`);
  if (directSwitchPoint) {
    debug(`头像菜单直接切换到目标身份：${targetName}`);
    for (const action of [
      { kind: "mouse-move", x: directSwitchPoint.x, y: directSwitchPoint.y },
      { kind: "mouse-down", button: "left" },
      { kind: "mouse-up", button: "left" },
    ]) {
      await api.action(action);
      await sleep(180);
    }
    await api.waitForNetworkIdle(20_000).catch(() => undefined);
    return;
  }

  const seeAllPoint = await api.evaluate<{ x: number; y: number } | null>(`(() => {
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const button = [...document.querySelectorAll('button, [role="button"]')].find(
      (el) => visible(el) &&
        /^(See all profiles|Voir tous les profils|查看所有个人主页)$/i.test(
          (el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim(),
        ),
    );
    if (!button) return null;
    const rect = button.getBoundingClientRect();
    return { x: rect.left + rect.width / 2, y: rect.top + rect.height / 2 };
  })()`);
  if (!seeAllPoint) {
    throw new AppError(
      "FACEBOOK_SEE_ALL_PROFILES_NOT_FOUND",
      "Facebook 头像菜单找不到 See all profiles",
    );
  }
  for (const action of [
    { kind: "mouse-move", x: seeAllPoint.x, y: seeAllPoint.y },
    { kind: "mouse-down", button: "left" },
    { kind: "mouse-up", button: "left" },
  ]) {
    await api.action(action);
    await sleep(160);
  }
  await api.waitForExpression(
    `/Select profile|Sélectionner un profil|选择个人主页/i.test(document.body?.innerText || '')`,
    30_000,
    "Facebook Select profile 面板",
  );

  const target = await api.evaluate<{
    point: { x: number; y: number };
    currentlySelected: boolean;
  } | null>(`(() => {
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
    const wanted = clean(${JSON.stringify(targetName)}).toLocaleLowerCase();
    const dialogs = [...document.querySelectorAll('[role="dialog"]')].filter(
      (el) => visible(el) && /Select profile|Sélectionner un profil|选择个人主页/i.test(el.innerText || ''),
    );
    const dialog = dialogs[dialogs.length - 1];
    if (!dialog) return null;
    const row = [...dialog.querySelectorAll('button, [role="button"]')].find((el) => {
      if (!visible(el)) return false;
      const text = clean(el.getAttribute('aria-label') || el.innerText).toLocaleLowerCase();
      return text === wanted || text.startsWith(wanted + ',') || text.startsWith(wanted + ' ');
    });
    if (!row) return null;
    const rect = row.getBoundingClientRect();
    return {
      point: { x: rect.left + rect.width / 2, y: rect.top + rect.height / 2 },
      currentlySelected: /currently selected|actuellement sélectionné|当前已选择/i.test(
        row.getAttribute('aria-label') || row.innerText || '',
      ),
    };
  })()`);
  if (!target) {
    throw new AppError(
      "FACEBOOK_PROFILE_ROW_NOT_FOUND",
      `Facebook Select profile 面板找不到身份：${targetName}`,
    );
  }
  if (target.currentlySelected) {
    await api.action({ kind: "press", key: "Escape" }).catch(() => undefined);
    debug(`当前已选择目标身份：${targetName}`);
    return;
  }
  for (const action of [
    { kind: "mouse-move", x: target.point.x, y: target.point.y },
    { kind: "mouse-down", button: "left" },
    { kind: "mouse-up", button: "left" },
  ]) {
    await api.action(action);
    await sleep(170);
  }
  await sleep(900);

  const confirmPoint = await api.evaluate<{ x: number; y: number } | null>(`(() => {
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
    const dialogs = [...document.querySelectorAll('[role="dialog"]')].filter(
      (el) => visible(el) && /Select profile|Sélectionner un profil|选择个人主页/i.test(el.innerText || ''),
    );
    const dialog = dialogs[dialogs.length - 1];
    if (!dialog) return null;
    const candidates = [...dialog.querySelectorAll('button, [role="button"]')].filter(
      (el) => visible(el) &&
        /^(Switch|Changer|切换)$/i.test(clean(el.innerText || el.getAttribute('aria-label'))),
    );
    if (!candidates.length) return null;
    candidates.sort((left, right) => {
      const a = left.getBoundingClientRect();
      const b = right.getBoundingClientRect();
      return b.bottom - a.bottom || a.left - b.left;
    });
    const rect = candidates[0].getBoundingClientRect();
    return { x: rect.left + rect.width / 2, y: rect.top + rect.height / 2 };
  })()`);
  if (confirmPoint) {
    debug(`点击 Select profile 左下角 Switch 确认：${targetName}`);
    for (const action of [
      { kind: "mouse-move", x: confirmPoint.x, y: confirmPoint.y },
      { kind: "mouse-down", button: "left" },
      { kind: "mouse-up", button: "left" },
    ]) {
      await api.action(action);
      await sleep(170);
    }
  }
  await api.waitForExpression(
    `!/Select profile|Sélectionner un profil|选择个人主页/i.test(document.body?.innerText || '') ||
     ![...document.querySelectorAll('[role="dialog"]')].some((el) =>
       /Select profile|Sélectionner un profil|选择个人主页/i.test(el.innerText || '')
     )`,
    30_000,
    `Facebook 确认切换身份：${targetName}`,
  );
  await api.waitForNetworkIdle(20_000).catch(() => undefined);
}

async function switchFacebookToPersonalProfile(
  api: PinchTabApi,
  knownPageNames: Set<string>,
): Promise<void> {
  let personalName = "";
  for (let attempt = 1; attempt <= 3; attempt++) {
    await openFacebookProfileMenu(api);
    const switchNodes = (await api.interactiveNodes()).filter(
      (node) => node.role === "button" && /^Switch to /i.test(cleanText(node.name)),
    );
    const personalSwitch = switchNodes.find((node) => {
      const profileName = normalizedTitle(
        cleanText(node.name).replace(/^Switch to\s+/i, ""),
      );
      return !knownPageNames.has(profileName);
    });
    if (!personalSwitch) {
      await api.action({ kind: "press", key: "Escape" }).catch(() => undefined);
      log(
        attempt === 1
          ? "当前已在个人账号上下文，无需切换 profile"
          : "已确认切换到个人账号，继续创建 Page",
      );
      return;
    }

    personalName = cleanText(personalSwitch.name).replace(/^Switch to\s+/i, "");
    debug(`切换到个人账号以创建 Page：${personalSwitch.name}（${attempt}/3）`);
    await selectFacebookProfileInSwitcher(api, personalName);
    await api.waitForNetworkIdle(20_000).catch(() => undefined);
    await verifyFacebookActiveProfile(api, personalName);
    debug(`已确认个人账号：${personalName}`);
    return;
  }
  throw new AppError(
    "FACEBOOK_PERSONAL_PROFILE_SWITCH_FAILED",
    `连续三次未能确认切回个人账号${personalName ? ` ${personalName}` : ""}`,
  );
}

async function verifyFacebookActiveProfile(
  api: PinchTabApi,
  targetName: string,
): Promise<void> {
  const deadline = Date.now() + 30_000;
  let attempts = 0;
  while (Date.now() < deadline) {
    attempts++;
    await openFacebookProfileMenu(api);
    const switches = (await api.interactiveNodes()).filter(
      (node) => node.role === "button" && /^Switch to /i.test(cleanText(node.name)),
    );
    const targetStillOffered = switches.some(
      (node) =>
        normalizedTitle(cleanText(node.name).replace(/^Switch to\s+/i, "")) ===
        normalizedTitle(targetName),
    );
    await api.action({ kind: "press", key: "Escape" }).catch(() => undefined);
    if (!targetStillOffered) {
      debug(`已确认当前 Facebook 身份：${targetName}`);
      return;
    }
    await sleep(500);
  }
  throw new AppError(
    "FACEBOOK_PROFILE_SWITCH_NOT_CONFIRMED",
    `未能确认切换到子主页 ${targetName}，已停止后续发布操作`,
    { attempts },
  );
}

async function useFacebookPageIfPrompted(
  api: PinchTabApi,
  expectedPageName?: string,
): Promise<boolean> {
  const findUsePage = () =>
    api.evaluate<string | null>(`(() => {
      ${cssPathFunction()}
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      };
      const button = [...document.querySelectorAll('button, [role="button"]')].find(
        (el) => visible(el) &&
          /^(Use Page|Utiliser la Page|使用主页)$/i.test(
            (el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim(),
          ),
      );
      return button ? cssPath(button) : null;
    })()`);

  let selector = await findUsePage();
  if (!selector) {
    const switchPromptSelector = await api.evaluate<string | null>(`(() => {
      ${cssPathFunction()}
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      };
      const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
      const wanted = clean(${JSON.stringify(expectedPageName || "")}).toLocaleLowerCase();
      const button = [...document.querySelectorAll('button, [role="button"]')].find((el) => {
        if (!visible(el) || !/^(Switch|Changer|切换)$/i.test(
          clean(el.innerText || el.getAttribute('aria-label')),
        )) return false;
        let node = el;
        for (let depth = 0; depth < 8 && node; depth++, node = node.parentElement) {
          const text = clean(node.innerText).toLocaleLowerCase();
          if (/Switch into .* Page|Passer sur la Page|切换到.*主页/i.test(text) &&
              (!wanted || text.includes(wanted))) return true;
        }
        return false;
      });
      return button ? cssPath(button) : null;
    })()`);
    if (!switchPromptSelector) return false;
    debug(`检测到 Switch into ${expectedPageName || "Page"} 提示，点击左侧 Switch`);
    for (const mode of ["dom", "dispatch", undefined] as const) {
      await api.action({
        kind: "click",
        selector: switchPromptSelector,
        ...(mode ? { mode } : { humanize: true }),
      }).catch(() => undefined);
      for (let poll = 0; poll < 20; poll++) {
        await sleep(500);
        const promptStillVisible = await api.evaluate<boolean>(`(() => {
          const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
          return [...document.querySelectorAll('button, [role="button"]')].some((el) => {
            const rect = el.getBoundingClientRect();
            if (rect.width < 2 || rect.height < 2) return false;
            if (!/^(Switch|Changer|切换)$/i.test(
              clean(el.innerText || el.getAttribute('aria-label')),
            )) return false;
            let node = el;
            for (let depth = 0; depth < 8 && node; depth++, node = node.parentElement) {
              if (/Switch into .* Page|Passer sur la Page|切换到.*主页/i.test(
                clean(node.innerText),
              )) return true;
            }
            return false;
          });
        })()`).catch(() => false);
        if (!promptStillVisible) {
          await api.waitForNetworkIdle(15_000).catch(() => undefined);
          debug(`已通过 Switch 进入主页：${expectedPageName || "Page"}`);
          return true;
        }
      }
    }
    throw new AppError(
      "FACEBOOK_ENTER_PAGE_FAILED",
      `Facebook 出现进入主页提示，但未能切换到 ${expectedPageName || "目标主页"}`,
    );
  }
  debug("检测到 Facebook Use Page 弹窗，切换为子主页身份");
  for (const mode of ["dom", "dispatch", undefined] as const) {
    await api.action({
      kind: "click",
      selector,
      ...(mode ? { mode } : { humanize: true }),
    }).catch((error) => {
      const message = (error as Error).message || "";
      if (
        !/unexpected page navigation|navigation_changed/i.test(message) &&
        (!(error instanceof PinchTabHttpError) || error.status !== 409)
      ) {
        throw error;
      }
    });
    for (let poll = 0; poll < 20; poll++) {
      await sleep(500);
      selector = await findUsePage().catch(() => null);
      if (!selector) {
        await api.waitForNetworkIdle(15_000).catch(() => undefined);
        debug("Facebook Use Page 已确认");
        return true;
      }
    }
  }
  throw new AppError(
    "FACEBOOK_USE_PAGE_FAILED",
    "Facebook 出现 Use Page 弹窗，但连续三次点击仍未切换到主页身份",
  );
}

async function clickFacebookSwitchProfilesConfirmation(api: PinchTabApi): Promise<void> {
  const point = await api.evaluate<{ x: number; y: number } | null>(`(() => {
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
    const dialog = [...document.querySelectorAll('[role="dialog"]')]
      .filter((el) => visible(el) && /Switch profiles|Changer de profil|切换个人主页/i.test(el.innerText || ''))
      .at(-1);
    if (!dialog) return null;
    const candidates = [...dialog.querySelectorAll('button, [role="button"]')].filter(
      (el) => visible(el) &&
        /^(Switch|Changer|切换)$/i.test(clean(el.innerText || el.getAttribute('aria-label'))),
    );
    if (!candidates.length) return null;
    candidates.sort((left, right) => {
      const a = left.getBoundingClientRect();
      const b = right.getBoundingClientRect();
      return b.bottom - a.bottom || a.left - b.left;
    });
    const rect = candidates[0].getBoundingClientRect();
    return { x: rect.left + rect.width / 2, y: rect.top + rect.height / 2 };
  })()`);
  if (!point) {
    throw new AppError(
      "FACEBOOK_SWITCH_PROFILES_CONFIRM_NOT_FOUND",
      "Facebook Switch profiles 弹窗找不到左下角 Switch 按钮",
    );
  }
  debug("点击 Switch profiles 弹窗左下角 Switch 确认");
  for (const action of [
    { kind: "mouse-move", x: point.x, y: point.y },
    { kind: "mouse-down", button: "left" },
    { kind: "mouse-up", button: "left" },
  ]) {
    await api.action(action);
    await sleep(180);
  }
}

async function openFacebookCreatePageFromProfileMenu(
  api: PinchTabApi,
  options: CliOptions,
  knownPageNames: Set<string>,
): Promise<void> {
  await switchFacebookToPersonalProfile(api, knownPageNames);

  await api.navigate(FACEBOOK_PAGES_URL);
  await api.waitForExpression(
    `[...document.querySelectorAll('button, [role="button"], a')].some((el) =>
      /^(Create Page|Créer une Page|创建主页)$/i.test(
        (el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim()
      )
    )`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook 个人账号 Pages 页面",
  );
  const createPage = await findVisibleClickableByText(api, [
    "Create Page",
    "Créer une Page",
    "创建主页",
  ]);
  if (!createPage) {
    throw new AppError("FACEBOOK_CREATE_PAGE_MENU_NOT_FOUND", "Pages 左侧找不到 Create Page");
  }
  log(`Facebook 左侧入口：${createPage.text}`);
  await api.humanClick(createPage.selector).catch((error) => {
    if (!(error instanceof PinchTabHttpError) || error.status !== 409) throw error;
  });
  await api.waitForExpression(
    `/Which option is best for you|Quelle option vous convient|哪个选项最适合你/i.test(document.body?.innerText || '')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook Create Page 类型选择",
  );
  const publicPage = await api.clickInteractiveName(
    ["Public Page", "Page publique", "公开主页"],
    ["radio", "button"],
  ).catch((error) => {
    warn(`Public Page ref 点击失效，改用可见元素点击：${(error as Error).message}`);
    return false;
  });
  if (!publicPage) {
    const selected = await clickAnyVisibleTextCenter(api, [
      "Public Page",
      "Page publique",
      "公开主页",
    ]);
    if (!selected) {
      throw new AppError("FACEBOOK_PUBLIC_PAGE_OPTION_NOT_FOUND", "Create Page 中找不到 Public Page");
    }
  }
  await clickFacebookWizardControl(api, ["Next", "Suivant", "下一步"], "Public Page 下一步");
  await api.waitForExpression(
    `/Create new Page|Créer une nouvelle Page|创建新主页/i.test(document.body?.innerText || '')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook Create new Page 介绍页",
  );
  await clickFacebookWizardControl(
    api,
    ["Get started", "Commencer", "开始使用"],
    "Create new Page Get started",
  );
  await api.waitForExpression(
    `location.href.includes('/pages/create') ||
     (document.readyState === 'complete' && document.querySelectorAll('input').length > 1)`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook Create page 表单",
  );
  await jitter(options, 1);
}

async function switchFacebookPageThroughCreatePost(
  api: PinchTabApi,
  page: FacebookPage,
  options: CliOptions,
): Promise<void> {
  debug(`通过身份切换面板切换到子主页：${page.name}`);
  await openFacebookProfileMenu(api);
  await selectFacebookProfileInSwitcher(api, page.name);
  await api.waitForNetworkIdle(20_000).catch(() => undefined);
  await verifyFacebookActiveProfile(api, page.name);
  await api.navigate(page.url);
  await api.waitForExpression(
    `document.readyState === 'complete' && !!document.querySelector('[role="main"]')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    `Facebook 子主页 ${page.name}`,
  );
  await useFacebookPageIfPrompted(api, page.name);

  const reelsDeadline = Date.now() + 30000;
  let reelsTab: { ref: string; role: string; name: string } | undefined;
  while (Date.now() < reelsDeadline && !reelsTab) {
    await sleep(500);
    reelsTab = (await api.interactiveNodes()).find(
      (node) => node.role === "tab" && /^Reels$/i.test(cleanText(node.name)),
    );
  }
  if (reelsTab) {
    await api.action({ kind: "click", ref: reelsTab.ref, humanize: true });
  } else {
    warn(`Facebook 子主页 ${page.name} 未加载 Reels tab，回退打开 Reels 页面`);
    const reelsUrl = new URL(page.url);
    reelsUrl.searchParams.set("sk", "reels_tab");
    await api.navigate(reelsUrl.toString());
    await api.waitForExpression(
      `document.readyState === 'complete' && !!document.querySelector('[role="main"]')`,
      FACEBOOK_AUTH_TIMEOUT_MS,
      `${page.name} Reels 回退页面`,
    );
    await clickFacebookProfileTab(api, ["Reels"], "Reels").catch(() => {
      warn(`${page.name} 的 Reels tab 角色未暴露，继续等待 Create reel 内容`);
    });
  }
  await useFacebookPageIfPrompted(api, page.name);
  await api.waitForExpression(
    `/Create reel|Créer un reel|创建 reel/i.test(document.body?.innerText || '')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    `Facebook ${page.name} Reels tab`,
  );
  await jitter(options, 1);
}

async function closeFacebookUploadPopupIfPresent(api: PinchTabApi): Promise<boolean> {
  const closeSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim().toLocaleLowerCase();
    const dialogs = [...document.querySelectorAll('[role="dialog"], [aria-modal="true"]')]
      .filter((el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 2 && rect.height > 2 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      });
    for (const dialog of dialogs) {
      const text = clean(dialog.innerText || dialog.textContent || '');
      const isMainEditor = /describe your reel|add ai label|uploaded media/i.test(text);
      const isUploadPopup = /upload|uploading|processing|choose file|select (a )?video|téléversement|traitement/i.test(text);
      if (isMainEditor || !isUploadPopup) continue;
      const close = [...dialog.querySelectorAll('button, [role="button"]')].find((el) => {
        const label = clean(el.innerText || el.getAttribute('aria-label') || el.getAttribute('title') || '');
        const rect = el.getBoundingClientRect();
        return rect.width > 2 && rect.height > 2 &&
          /^(close|fermer|关闭|×|x|done|terminé|完成)$/.test(label);
      });
      if (close) return cssPath(close);
    }
    return null;
  })()`);
  if (!closeSelector) return false;

  await api.humanClick(closeSelector);
  await sleep(800);
  const stillOpen = await api.evaluate<boolean>(`(() => {
    const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim().toLocaleLowerCase();
    return [...document.querySelectorAll('[role="dialog"], [aria-modal="true"]')].some((el) => {
      const text = clean(el.innerText || el.textContent || '');
      return /upload|uploading|processing|téléversement|traitement/i.test(text) &&
        !/describe your reel|add ai label|uploaded media/i.test(text);
    });
  })()`);
  if (stillOpen) {
    warn("Facebook 视频上传弹窗点击关闭后仍未消失");
  } else {
    log("Facebook 视频上传弹窗已关闭");
  }
  return !stillOpen;
}

async function saveFacebookImageEditor(api: PinchTabApi, label: string): Promise<void> {
  let clickedSave = false;
  for (let step = 0; step < 6; step++) {
    await sleep(step === 0 ? 2500 : 1200);
    const dialogOpen = await api.evaluate<boolean>(
      `!!document.querySelector('[role="dialog"]')`,
    ).catch(() => false);
    const saveSelector = await api.evaluate<string | null>(`(() => {
      ${cssPathFunction()}
      const normalize = (value) => (value || '').replace(/\\s+/g, ' ').trim().toLocaleLowerCase();
      const labels = ['save', 'save changes', 'enregistrer', '保存', 'done', 'terminé', '完成', 'apply', 'appliquer', '应用'];
      const candidates = [...document.querySelectorAll('button, [role="button"], input[type="submit"]')]
        .filter((el) => {
          const text = normalize(el.innerText || el.value || el.getAttribute('aria-label') || '');
          const rect = el.getBoundingClientRect();
          const style = getComputedStyle(el);
          const disabled = el.disabled || el.getAttribute('aria-disabled') === 'true';
          return !disabled && rect.width > 2 && rect.height > 2 &&
            style.display !== 'none' && style.visibility !== 'hidden' &&
            labels.some((item) => text === item || text.startsWith(item + ' '));
        });
      return candidates.length ? cssPath(candidates[candidates.length - 1]) : null;
    })()`).catch(() => null);
    if (saveSelector) {
      await api.humanClick(saveSelector);
      clickedSave = true;
      continue;
    }
    if (!dialogOpen) {
      if (!clickedSave) log(`${label}已直接应用，无需额外保存`);
      else log(`${label}保存完成`);
      return;
    }
  }
  if (clickedSave) {
    log(`${label}保存操作已完成`);
    return;
  }
  throw new AppError(
    "FACEBOOK_IMAGE_SAVE_BUTTON_NOT_FOUND",
    `Facebook ${label}上传后找不到保存按钮`,
  );
}

async function clickFacebookWizardControl(
  api: PinchTabApi,
  labels: string[],
  stepLabel: string,
  timeoutMs = FACEBOOK_AUTH_TIMEOUT_MS,
): Promise<void> {
  await api.waitForExpression(
    `(() => {
      const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim().toLocaleLowerCase();
      const wanted = ${JSON.stringify(labels)}.map(clean);
      return [...document.querySelectorAll('button, a, [role="button"], input[type="submit"]')].some((el) => {
        const text = clean(el.innerText || el.value || el.getAttribute('aria-label') || '');
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        const disabled = el.disabled || el.getAttribute('aria-disabled') === 'true';
        return !disabled && rect.width > 2 && rect.height > 2 &&
          style.display !== 'none' && style.visibility !== 'hidden' &&
          wanted.some((item) => text === item || text.includes(item));
      });
    })()`,
    timeoutMs,
    stepLabel,
  );
  const control = await findVisibleClickableByText(api, labels);
  if (!control) {
    throw new AppError("FACEBOOK_WIZARD_CONTROL_NOT_FOUND", `${stepLabel}找不到可点击按钮`);
  }
  log(`Facebook 主页向导：${control.text}`);
  try {
    await clickTextElementAnyMode(api, labels);
  } catch {
    const clicked = await clickAnyVisibleTextCenter(api, labels);
    if (!clicked) {
      await sleep(1500);
      const stillPresent = await findVisibleClickableByText(api, labels);
      if (stillPresent) throw new AppError("CLICK_FAILED", `${stepLabel}无法点击`);
    }
  }
}

async function dismissBrowserDialogIfPresent(api: PinchTabApi): Promise<void> {
  const current = await api.request<{ tabId?: string }>("/url", {
    timeoutMs: 5000,
    retries: 0,
  }).catch(() => ({ tabId: api.tabId }));
  const tabId = api.tabId || current?.tabId;
  if (!tabId) return;

  const hasDialog = async () =>
    api.request<{ dialogPresent?: boolean }>(
      `/tabs/${encodeURIComponent(tabId)}/state`,
      { timeoutMs: 5000, retries: 0 },
    )
      .then((state) => !!state.dialogPresent)
      .catch(() => false);

  if (!(await hasDialog())) return;
  log("检测到浏览器系统模态弹窗，使用 Enter 确认离开");
  for (const action of [
    { kind: "press", key: "Enter" },
    { kind: "keydown", key: "Enter" },
    { kind: "keyup", key: "Enter" },
  ]) {
    await api.action(action).catch(() => undefined);
    await sleep(600);
    if (!(await hasDialog())) return;
  }

  warn("Enter 未清除系统模态弹窗，回退使用 PinchTab dialog accept");
  await api.request("/dialog", {
    body: { action: "accept" },
    timeoutMs: 5000,
    retries: 0,
  }).catch(() => undefined);
}

async function switchFacebookPageIdentity(
  api: PinchTabApi,
  pageName: string,
): Promise<void> {
  await dismissBrowserDialogIfPresent(api);
  await api.navigate("https://www.facebook.com/");
  await api.waitForExpression(
    `document.readyState === 'complete' && !!document.querySelector('[aria-label="Account, your profile"]')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    `切换到主页 ${pageName}`,
  );
  const accountSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const el = document.querySelector('[aria-label="Account, your profile"]');
    return el ? cssPath(el) : null;
  })()`);
  if (!accountSelector) return;
  await api.humanClick(accountSelector).catch(() => undefined);
  await sleep(5000);
  const switchNode = (await api.interactiveNodes()).find(
    (node) =>
      node.role === "button" &&
      normalizedTitle(cleanText(node.name).replace(/^Switch to\s+/i, "")) ===
        normalizedTitle(pageName),
  );
  if (!switchNode) {
    debug(`当前可能已是目标主页，无需切换：${pageName}`);
    return;
  }
  await api.action({ kind: "click", ref: switchNode.ref, humanize: true }).catch((error) => {
    if (!(error instanceof PinchTabHttpError) || error.status !== 409) throw error;
  });
  await sleep(3500);
  debug(`已切换到主页身份：${pageName}`);
}

async function ensureFacebookPageManageMode(
  api: PinchTabApi,
  pageName: string,
): Promise<void> {
  for (let attempt = 0; attempt < 3; attempt++) {
    const text = await api.bodyText();
    if (/Manage Page/i.test(text) && text.includes(pageName)) {
      if (attempt > 0) debug(`已进入主页管理身份：${pageName}`);
      return;
    }
    const nodes = await api.interactiveNodes();
    const usePage = nodes.find(
      (node) => node.role === "button" && /^Use Page$/i.test(cleanText(node.name)),
    );
    if (usePage) {
      await api.action({ kind: "click", ref: usePage.ref, humanize: true });
      await sleep(3500);
      continue;
    }
    const switchPrompt =
      new RegExp(`Switch into ${pageName.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}'?s? Page`, "i").test(text) ||
      /Switch profiles|Switch to .* for more features/i.test(text);
    if (!switchPrompt) {
      if (attempt === 0) {
        await sleep(1500);
        continue;
      }
      if (attempt > 0) debug(`已进入主页管理身份：${pageName}`);
      return;
    }
    const switchButton = nodes.find(
      (node) => node.role === "button" && /^Switch$/i.test(cleanText(node.name)),
    );
    if (!switchButton) {
      throw new AppError("FACEBOOK_PAGE_SWITCH_NOT_FOUND", `找不到切换进入 ${pageName} Page 的按钮`);
    }
    await api.action({ kind: "click", ref: switchButton.ref, humanize: true });
    await sleep(3000);
  }
  throw new AppError("FACEBOOK_PAGE_SWITCH_INCOMPLETE", `连续三次仍无法切换到 ${pageName} 管理身份`);
}

async function clickFacebookProfileTab(
  api: PinchTabApi,
  names: string[],
  label: string,
  timeoutMs = 30_000,
): Promise<void> {
  const wanted = names.map(normalizedTitle);
  const deadline = Date.now() + timeoutMs;
  let tab: { ref: string; name: string } | undefined;
  while (Date.now() < deadline && !tab) {
    tab = (await api.interactiveNodes()).find(
      (node) =>
        node.role === "tab" &&
        wanted.includes(normalizedTitle(cleanText(node.name))),
    );
    if (!tab) await sleep(500);
  }
  if (!tab) {
    throw new AppError("FACEBOOK_PROFILE_TAB_NOT_FOUND", `Facebook 主页找不到 ${label} tab`);
  }
  log(`Facebook 主页 tab：${tab.name}`);
  await api.action({ kind: "click", ref: tab.ref, humanize: true }).catch((error) => {
    if (!(error instanceof PinchTabHttpError) || error.status !== 409) throw error;
  });
  await sleep(1200);
}

async function fillFacebookPageBio(
  api: PinchTabApi,
  bio: string,
  options: CliOptions,
): Promise<void> {
  if (!bio) {
    warn("homepages.json 当前主页没有 bio，跳过 Add a bio");
    return;
  }

  await api.waitForExpression(
    `document.readyState === 'complete' && !!document.querySelector('[role="main"]')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook 主页 Bio 页面",
  );
  if ((await api.bodyText()).includes(bio)) {
    log(`主页 Bio 已存在，跳过：${bio}`);
    return;
  }
  await clickFacebookProfileTab(api, ["About", "À propos", "关于"], "About");
  await clickFacebookProfileTab(
    api,
    ["Details about you", "Détails à propos de vous", "关于你的详情", "Intro", "Présentation", "简介"],
    "Details about you / Intro",
    6_000,
  ).catch(() => {
    log("当前主页版本没有 Details about you/Intro tab，直接在 About 页面查找 Bio");
  });
  await api.waitForExpression(
    `/Bio|About you|Add a bio|Edit bio|Write some details about yourself|Ajouter une bio|Modifier la bio|添加简介|编辑简介/i.test(document.body?.innerText || '')`,
    60000,
    "Facebook About Intro Bio",
  );
  const bioControl = (await api.interactiveNodes()).find(
    (node) =>
      ["button", "link"].includes(node.role) &&
      /^(About you|Add a bio|Edit bio|Write some details about yourself|Ajouter une bio|Modifier la bio|添加简介|编辑简介)$/i.test(
        cleanText(node.name),
      ),
  );
  if (!bioControl) {
    throw new AppError("FACEBOOK_ADD_BIO_NOT_FOUND", "Facebook Website About Intro 找不到 Bio 入口");
  }
  log(`Facebook About Intro Bio 入口：${bioControl.name}`);
  await api.action({ kind: "click", ref: bioControl.ref, humanize: true }).catch((error) => {
    if (!(error instanceof PinchTabHttpError) || error.status !== 409) throw error;
  });
  await sleep(1000);
  await api.waitForExpression(
    `/About you|Introduce yourself|Edit bio|À propos de vous|Présentez-vous|关于你/i.test(document.body?.innerText || '')`,
    60000,
    "Facebook About you 输入步骤",
  );
  let bioInputNode: { ref: string; name: string } | undefined;
  const bioInputDeadline = Date.now() + 30000;
  while (Date.now() < bioInputDeadline && !bioInputNode) {
    bioInputNode = (await api.interactiveNodes()).find(
      (node) =>
        node.role === "textbox" &&
        /Introduce yourself|About you|Présentez-vous|关于你/i.test(node.name),
    );
    if (!bioInputNode) await sleep(500);
  }
  if (!bioInputNode) {
    throw new AppError("FACEBOOK_ABOUT_YOU_NOT_FOUND", "Facebook About you 找不到输入框");
  }
  log(`Facebook Intro Bio 输入框：${bioInputNode.name}`);
  try {
    await api.action({ kind: "fill", ref: bioInputNode.ref, text: bio });
  } catch {
    await api.action({ kind: "focus", ref: bioInputNode.ref });
    await api.action({ kind: "type", ref: bioInputNode.ref, text: bio });
  }
  await sleep(1000);

  const saveNode = (await api.interactiveNodes()).find(
    (node) =>
      node.role === "button" &&
      /^(Save|Enregistrer|保存|Done|Terminé|完成)$/i.test(cleanText(node.name)),
  );
  if (!saveNode) {
    throw new AppError("FACEBOOK_BIO_SAVE_NOT_FOUND", "Facebook About you 找不到保存按钮");
  }
  log(`Facebook Intro Bio 保存：${saveNode.name}`);
  await api.action({ kind: "click", ref: saveNode.ref, humanize: true });
  await sleep(2500);
  log("Facebook About you 已保存");
}

async function fillFacebookPageLocation(
  api: PinchTabApi,
  page: FacebookPage,
  options: CliOptions,
): Promise<void> {
  await api.navigate(page.url);
  await api.waitForExpression(
    `document.readyState === 'complete' && !!document.querySelector('[role="main"]')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    `Facebook 主页 ${page.name} About`,
  );
  await clickFacebookProfileTab(api, ["About", "À propos", "关于"], "About");
  await api.waitForExpression(
    `/Personal details|Informations personnelles|个人详情/i.test(document.body?.innerText || '')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook Personal Details",
  );
  await clickFacebookProfileTab(
    api,
    ["Personal details", "Informations personnelles", "个人详情"],
    "Personal details",
  );
  let nodes = await api.interactiveNodes();
  const locationAlreadySet = nodes.some(
    (node) =>
      node.role === "button" &&
      /Edit current city|currently New York|Modifier la ville actuelle|当前城市.*New York/i.test(
        cleanText(node.name),
      ),
  );
  if (locationAlreadySet) {
    const shareNo = nodes.find(
      (node) => node.role === "button" && /^(No|Non|否)$/i.test(cleanText(node.name)),
    );
    if (shareNo) {
      await api.action({ kind: "click", ref: shareNo.ref, humanize: true }).catch(() => undefined);
      await sleep(800);
    }
    log(`主页 Location 已是 New York，跳过：${page.name}`);
    return;
  }
  let cityInput = nodes.find(
    (node) => node.role === "combobox" && /Current city|Ville actuelle|当前城市/i.test(node.name),
  );
  let cityButton = nodes.find(
    (node) =>
      node.role === "button" &&
      /^(Current city or town|Current city|Ville actuelle|当前城市)$/i.test(cleanText(node.name)),
  );
  const cityControlDeadline = Date.now() + 30000;
  while (Date.now() < cityControlDeadline && !cityInput && !cityButton) {
    await sleep(500);
    nodes = await api.interactiveNodes();
    cityInput = nodes.find(
      (node) => node.role === "combobox" && /Current city|Ville actuelle|当前城市/i.test(node.name),
    );
    cityButton = nodes.find(
      (node) =>
        node.role === "button" &&
        /^(Current city or town|Current city|Ville actuelle|当前城市)$/i.test(cleanText(node.name)),
    );
  }
  if (cityInput?.value && /New York/i.test(cityInput.value)) {
    log(`主页 Location 已是 New York，跳过：${page.name}`);
    return;
  }
  if (!cityInput) {
    if (!cityButton) {
      throw new AppError("FACEBOOK_LOCATION_INPUT_NOT_FOUND", "Personal details 找不到 Current city");
    }
    await api.action({ kind: "click", ref: cityButton.ref, humanize: true });
    const inputDeadline = Date.now() + 30000;
    while (Date.now() < inputDeadline && !cityInput) {
      await sleep(500);
      nodes = await api.interactiveNodes();
      cityInput = nodes.find(
        (node) => node.role === "combobox" && /Current city|Ville actuelle|当前城市/i.test(node.name),
      );
    }
  }
  if (!cityInput) {
    throw new AppError("FACEBOOK_LOCATION_INPUT_NOT_FOUND", "Current city 编辑器未出现");
  }
  await api.action({ kind: "fill", ref: cityInput.ref, text: "the United States" });

  let optionNodes: Array<{ ref: string; role: string; name: string }> = [];
  const optionDeadline = Date.now() + 60000;
  while (Date.now() < optionDeadline && optionNodes.length < 4) {
    await sleep(500);
    nodes = await api.interactiveNodes();
    optionNodes = nodes.filter((node) => node.role === "option");
  }
  const fourthOption =
    optionNodes.length >= 4 && /New York/i.test(optionNodes[3].name)
      ? optionNodes[3]
      : optionNodes.find((node) => /^New York, New York/i.test(node.name));
  if (!fourthOption) {
    throw new AppError(
      "FACEBOOK_LOCATION_NEW_YORK_NOT_FOUND",
      "Current city 建议列表中没有找到第 4 个 New York",
    );
  }
  log(`Facebook Location 第 4 个建议：${fourthOption.name}`);
  await api.action({ kind: "click", ref: fourthOption.ref, humanize: true });
  await sleep(1000);

  nodes = await api.interactiveNodes();
  const locationSave = nodes.find(
    (node) =>
      node.role === "button" &&
      /^(Current city save|Save|Enregistrer|保存)$/i.test(cleanText(node.name)),
  );
  if (!locationSave) {
    throw new AppError("FACEBOOK_LOCATION_SAVE_NOT_FOUND", "Current city 找不到保存按钮");
  }
  await api.action({ kind: "click", ref: locationSave.ref, humanize: true });
  const saveConfirmDeadline = Date.now() + 10000;
  while (Date.now() < saveConfirmDeadline) {
    await sleep(500);
    nodes = await api.interactiveNodes();
    const shareNo = nodes.find(
      (node) => node.role === "button" && /^(No|Non|否)$/i.test(cleanText(node.name)),
    );
    if (shareNo) {
      await api.action({ kind: "click", ref: shareNo.ref, humanize: true }).catch(() => undefined);
      await sleep(2000);
      break;
    }
    const savedCity = nodes.find(
      (node) =>
        node.role === "button" &&
        /Edit current city|currently New York|当前城市.*New York/i.test(cleanText(node.name)),
    );
    if (savedCity) break;
  }
  await dismissBrowserDialogIfPresent(api);
  await sleep(3000);
  log("Facebook Location 已设置为 New York, New York");
}

async function clickFacebookNextAndAdvance(
  api: PinchTabApi,
  label: string,
): Promise<boolean> {
  const findNextSelector = () =>
    api.evaluate<string | null>(`(() => {
      ${cssPathFunction()}
      const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim().toLocaleLowerCase();
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        const disabled =
          el.disabled ||
          el.getAttribute('aria-disabled') === 'true' ||
          style.pointerEvents === 'none';
        return !disabled && rect.width > 2 && rect.height > 2 &&
          rect.bottom > 0 && rect.top < innerHeight &&
          style.display !== 'none' && style.visibility !== 'hidden';
      };
      const next = [...document.querySelectorAll(
        'button, [role="button"], input[type="submit"], input[type="button"]'
      )].find((el) => visible(el) && /^(next|suivant|下一步|继续|continue)$/i.test(
        clean(el.innerText || el.value || el.getAttribute('aria-label')),
      ));
      return next ? cssPath(next) : null;
    })()`);

  const selector = await findNextSelector();
  if (!selector) return false;
  const before = await api.bodyText();
  for (const mode of ["dom", "dispatch", undefined] as const) {
    await api.action({
      kind: "click",
      selector,
      ...(mode ? { mode } : { humanize: true }),
    }).catch(() => undefined);
    for (let poll = 0; poll < 20; poll++) {
      await sleep(400);
      const after = await api.bodyText().catch(() => "");
      if (after && after !== before) {
        log(`${label}：页面已进入下一步`);
        return true;
      }
    }
  }
  return false;
}

async function completeFacebookPageCreationWizard(
  api: PinchTabApi,
  options: CliOptions,
): Promise<void> {
  await api.waitForExpression(
    `(document.body?.innerText || '').match(/Creator|Créateur|创作者|创建者/i) !== null ||
     [...document.querySelectorAll('button, [role="button"], input[type="submit"]')].some((el) => {
       const text = (el.innerText || el.value || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim();
       const rect = el.getBoundingClientRect();
       const disabled = el.disabled || el.getAttribute('aria-disabled') === 'true';
       return !disabled && rect.width > 2 && rect.height > 2 &&
         /^(Next|Suivant|下一步|继续|Continue)$/i.test(text);
     }) ||
     /Démarrer le selfie vidéo|Start video selfie|Confirmez que vous êtes bien une personne réelle|Confirm you are a real person/i.test(document.body?.innerText || '') ||
     /An error occurred while creating the page|Une erreur s'est produite lors de la création de la Page|创建主页时出错/i.test(document.body?.innerText || '')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook 主页 Creator 选择步骤",
  );
  const postCreateText = await api.bodyText();
  if (
    /An error occurred while creating the page|Une erreur s'est produite lors de la création de la Page|创建主页时出错/i.test(
      postCreateText,
    )
  ) {
    throw new AppError(
      "FACEBOOK_PAGE_CREATE_REJECTED",
      "Facebook 拒绝创建主页。请检查 Page policies，或更换一个未被限制创建主页的账号后重试。",
    );
  }
  if (
    /Démarrer le selfie vidéo|Start video selfie|Confirmez que vous êtes bien une personne réelle|Confirm you are a real person/i.test(
      postCreateText,
    )
  ) {
    throw new AppError(
      "FACEBOOK_PAGE_IDENTITY_CHALLENGE",
      "当前 Facebook 账号在创建主页时被要求真人验证或自拍视频。脚本不会继续处理，请更换账号后重试。",
    );
  }

  const creatorSelected = await api.evaluate<boolean>(`(() => {
    const radio = [...document.querySelectorAll('input[type="radio"]')].find(
      (el) => /CREATOR|CRÉATEUR|创作者/i.test(el.value || ''),
    );
    return !!radio?.checked;
  })()`).catch(() => false);
  const creator = creatorSelected ? false : await api.clickInteractiveName(
    ["Creator", "Créateur", "创作者", "创建者"],
    ["button", "radio"],
  );
  if (!creatorSelected && !creator) {
    const visibleCreator = await clickAnyVisibleTextCenter(api, [
      "Creator",
      "Créateur",
      "创作者",
      "创建者",
    ]);
    if (visibleCreator) {
      await sleep(800);
    }
  }
  await jitter(options, 0.8);
  const advancedFromCreatorOrFirstStep = await clickFacebookNextAndAdvance(
    api,
    "Facebook 主页向导",
  );
  if (!advancedFromCreatorOrFirstStep) {
    warn("Facebook 主页 Creator/当前步骤未检测到可推进的 Next，继续检查 A/B 向导内容");
  }

  let abWizardSeen = false;
  for (let attempt = 0; attempt < 10; attempt++) {
    const setupText = await api.bodyText();
    if (/An error occurred while creating the page|Une erreur s'est produite lors de la création de la Page|创建主页时出错/i.test(setupText)) {
      throw new AppError(
        "FACEBOOK_PAGE_CREATE_REJECTED",
        "Facebook 拒绝创建主页。请检查 Page policies，或更换一个未被限制创建主页的账号后重试。",
      );
    }
    if (
      /Step \d of \d|Étape \d sur \d|Finish setting up your Page|Page details|Choose Page type|Connect WhatsApp to your Page/i.test(
        setupText,
      )
    ) {
      abWizardSeen = true;
    }
    if (
      !abWizardSeen &&
      /Add profile picture|Add profile photo|Ajouter une photo de profil|添加头像/i.test(setupText)
    ) {
      break;
    }

    const done = await findVisibleClickableByText(api, [
      "Done",
      "Terminé",
      "Terminer",
      "完成",
    ]);
    if (done && abWizardSeen) {
      log(`Facebook 主页向导：${done.text}`);
      await clickFacebookWizardControl(
        api,
        ["Done", "Terminé", "Terminer", "完成"],
        "主页创建完成 Done",
      );
      break;
    }
    const skip = await findVisibleClickableByText(api, ["Skip", "Passer", "跳过"]);
    if (skip && abWizardSeen) {
      log(`Facebook 主页向导：${skip.text}`);
      await clickFacebookWizardControl(api, ["Skip", "Passer", "跳过"], "主页完善步骤 Skip");
      continue;
    }
    if (abWizardSeen) {
      const advanced = await clickFacebookNextAndAdvance(api, "Facebook A/B 主页向导");
      if (advanced) continue;
    }
    break;
  }
  if (abWizardSeen) {
    log("Facebook 新版 A/B 主页设置向导已处理");
    await api.waitForNetworkIdle(20_000).catch(() => undefined);
    await jitter(options, 1.5);
    return;
  }
  await api.waitForExpression(
    `[...document.querySelectorAll('input[type="file"]')].some((el) => /image/i.test(el.accept || '')) ||
     /(Profile picture|Profile photo|Cover photo|photo de profil|photo de couverture|头像|封面)/i.test(document.body?.innerText || '')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook 主页头像和封面步骤",
  );
  await jitter(options, 1);

  let profileInput = await markFacebookImageInput(
    api,
    [
      "Profile photo",
      "Add profile photo",
      "Add profile picture",
      "Upload profile photo",
      "Upload profile picture",
      "photo de profil",
      "头像",
      "个人头像",
    ],
    "wizard-profile",
  );
  if (!profileInput) {
    const addProfile = await findVisibleClickableByText(api, [
      "Add profile photo",
      "Add profile picture",
      "Upload profile photo",
      "Upload profile picture",
      "Ajouter une photo de profil",
      "添加头像",
      "上传头像",
    ]);
    if (addProfile) await api.humanClick(addProfile.selector).catch(() => undefined);
    await sleep(800);
    profileInput = await markFacebookImageInput(
      api,
      [
        "Profile photo",
        "Profile picture",
        "Add profile photo",
        "Add profile picture",
        "Upload profile picture",
        "Upload photo",
        "photo de profil",
        "头像",
      ],
      "wizard-profile",
    );
  }
  if (!profileInput) {
    throw new AppError("FACEBOOK_PAGE_PROFILE_INPUT_NOT_FOUND", "主页向导找不到头像上传输入");
  }
  await api.upload(profileInput, FACEBOOK_LOGO_PATH, "base64");
  await jitter(options, 1);

  let coverInput = await markFacebookImageInput(
    api,
    [
      "Cover photo",
      "Add cover photo",
      "Upload cover photo",
      "photo de couverture",
      "封面",
      "背景图",
    ],
    "wizard-cover",
  );
  if (!coverInput) {
    const addCover = await findVisibleClickableByText(api, [
      "Add cover photo",
      "Upload cover photo",
      "Ajouter une photo de couverture",
      "添加封面",
      "上传封面",
    ]);
    if (addCover) await api.humanClick(addCover.selector).catch(() => undefined);
    await sleep(800);
    coverInput = await markFacebookImageInput(
      api,
      ["Cover photo", "Add cover photo", "Upload photo", "photo de couverture", "封面", "背景图"],
      "wizard-cover",
    );
  }
  if (!coverInput) {
    throw new AppError("FACEBOOK_PAGE_COVER_INPUT_NOT_FOUND", "主页向导找不到封面上传输入");
  }
  await api.upload(coverInput, FACEBOOK_LOGO_PATH, "base64");
  await jitter(options, 2);

  await clickFacebookWizardControl(api, ["Next", "Suivant", "下一步", "继续", "Continue"], "头像和封面下一步");
  let finished = false;
  for (let step = 0; step < 5; step++) {
    await sleep(1200);
    const text = await api.bodyText();
    if (!/Step \d of 5|Étape \d sur 5|第 \d 步/i.test(text)) {
      finished = true;
      break;
    }
    const done = await findVisibleClickableByText(api, [
      "Done",
      "Terminé",
      "Terminer",
      "完成",
    ]);
    if (done) {
      log(`Facebook 主页向导：${done.text}`);
      await clickFacebookWizardControl(
        api,
        ["Done", "Terminé", "Terminer", "完成"],
        "主页创建完成 Done",
      );
      finished = true;
      break;
    }
    const skip = await findVisibleClickableByText(api, ["Skip", "Passer", "跳过"]);
    if (skip) {
      log(`Facebook 主页向导：${skip.text}`);
      await clickFacebookWizardControl(api, ["Skip", "Passer", "跳过"], "主页完善步骤 Skip");
      continue;
    }
    const next = await findVisibleClickableByText(api, [
      "Next",
      "Suivant",
      "下一步",
      "继续",
    ]);
    if (next) {
      log(`Facebook 主页向导：${next.text}`);
      await clickFacebookWizardControl(
        api,
        ["Next", "Suivant", "下一步", "继续"],
        "主页完善步骤 Next",
      );
      continue;
    }
  }
  if (!finished) {
    warn("Facebook 主页五步向导未检测到明确完成状态，继续验证主页列表");
  }
  await api.waitForNetworkIdle(20000);
  await jitter(options, 1.5);
}

async function applyFacebookPageBranding(
  api: PinchTabApi,
  page: FacebookPage,
  options: CliOptions,
): Promise<void> {
  log(`设置主页 Logo 和背景图：${page.name}`);
  await api.navigate(page.url);
  await api.waitForExpression(
    `document.readyState === 'complete' && !!document.querySelector('[role="main"]')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    `Facebook 主页 ${page.name}`,
  );
  await jitter(options, 1);

  let logoInput = await markFacebookImageInput(
    api,
    ["Upload photo", "Téléverser une photo", "上传照片"],
    "page-logo",
  );
  if (!logoInput) {
    const openedMenu = await api.clickInteractiveName(
      ["Profile picture actions", "Actions de la photo de profil", "头像操作"],
      ["button"],
    );
    if (!openedMenu) {
      const profileAction = await findVisibleClickableByText(api, [
        "Profile picture actions",
        "Actions de la photo de profil",
      ]);
      if (profileAction) await api.humanClick(profileAction.selector);
    }
    await api.waitForExpression(
      `[...document.querySelectorAll('[role="menuitem"], button, [role="button"]')].some((el) =>
        /choose profile picture|choisir une photo de profil|选择头像/i.test(
          (el.innerText || el.getAttribute('aria-label') || '').trim()
        )
      )`,
      30000,
      "Facebook 选择头像菜单",
    );
    const chooseLogo = await api.clickInteractiveName(
      ["Choose profile picture", "Choisir une photo de profil", "选择头像"],
      ["menuitem", "button"],
    );
    if (!chooseLogo) {
      const fallback = await findVisibleClickableByText(api, [
        "Choose profile picture",
        "Choisir une photo de profil",
        "选择头像",
      ]);
      if (!fallback) {
        throw new AppError(
          "FACEBOOK_LOGO_UPLOAD_MENU_NOT_FOUND",
          "Facebook 选择头像菜单中找不到上传入口",
        );
      }
      await api.humanClick(fallback.selector);
    }
    await api.waitForExpression(
      `[...document.querySelectorAll('input[type="file"]')].some((el) =>
        /upload photo|téléverser une photo|上传照片/i.test(
          el.closest('label, div')?.innerText || ''
        )
      )`,
      60000,
      "Facebook Logo 上传输入",
    );
    logoInput = await markFacebookImageInput(
      api,
      ["Upload photo", "Téléverser une photo", "上传照片"],
      "page-logo",
    );
  }
  if (!logoInput) {
    throw new AppError("FACEBOOK_LOGO_INPUT_NOT_FOUND", "Facebook 找不到 Logo 上传输入");
  }
  await api.upload(logoInput, FACEBOOK_LOGO_PATH, "base64");
  await saveFacebookImageEditor(api, "主页 Logo");
  await jitter(options, 1);

  await api.navigate(page.url);
  await api.waitForExpression(
    `document.readyState === 'complete' && !!document.querySelector('[role="main"]')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    `Facebook 主页 ${page.name} 背景设置`,
  );
  let coverInput = await markFacebookImageInput(
    api,
    ["Add cover photo", "Ajouter une photo de couverture", "添加封面照片"],
    "page-cover",
  );
  if (!coverInput) {
    const addCover = await findVisibleClickableByText(api, [
      "Add cover photo",
      "Ajouter une photo de couverture",
      "添加封面照片",
    ]);
    if (addCover) await api.humanClick(addCover.selector).catch(() => undefined);
    await sleep(1000);
    coverInput = await markFacebookImageInput(
      api,
      ["Add cover photo", "Ajouter une photo de couverture", "添加封面照片", "Upload photo"],
      "page-cover",
    );
  }
  if (!coverInput) {
    throw new AppError("FACEBOOK_COVER_INPUT_NOT_FOUND", "Facebook 找不到背景图上传输入");
  }
  await api.upload(coverInput, FACEBOOK_LOGO_PATH, "base64");
  await saveFacebookImageEditor(api, "主页背景图");
  log(`主页 Logo 和背景图设置完成：${page.name}`);
}

async function createOneFacebookPage(
  api: PinchTabApi,
  draft: HomepageDraft,
  options: CliOptions,
  knownPageNames: Set<string>,
): Promise<FacebookPage> {
  log(`创建主页：${draft.name}`);
  await openFacebookCreatePageFromProfileMenu(api, options, knownPageNames);
  await api.waitForExpression(
    `document.readyState === 'complete' && document.querySelectorAll('input').length > 1`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook 创建主页页",
  );

  let nodes = await api.interactiveNodes();
  const nameNode = nodes.find(
    (node) => node.role === "textbox" && /Nom de la Page|Page name/i.test(node.name),
  );
  if (!nameNode) {
    throw new AppError("PAGE_NAME_FIELD_NOT_FOUND", "Facebook 创建主页页找不到页面名称输入框");
  }
  await api.action({ kind: "fill", ref: nameNode.ref, text: draft.name });
  await jitter(options, 0.8);

  {
    nodes = await api.interactiveNodes();
    const categoryNode = nodes.find(
      (node) => node.role === "combobox" && /Catégorie|Category/i.test(node.name),
    );
    if (categoryNode) {
      await api.action({ kind: "click", ref: categoryNode.ref });
      const categoryQuery = "Episode";
      await api.action({ kind: "type", ref: categoryNode.ref, text: categoryQuery });
      await api.waitForExpression(
        `document.querySelectorAll('[role="option"]').length > 0 ||
         [...document.querySelectorAll('div, span, li, button')].some((el) => {
           const text = (el.innerText || el.textContent || '').replace(/\\s+/g, ' ').trim();
           const rect = el.getBoundingClientRect();
           const style = getComputedStyle(el);
           return /^(Episode|Épisode|剧集)$/i.test(text) &&
             rect.width > 2 && rect.height > 2 &&
             style.display !== 'none' && style.visibility !== 'hidden' &&
             Number(style.opacity || 1) > 0.05;
         })`,
        60000,
        "Facebook 主页类别建议",
      );
      await api.waitForExpression(
        `[...document.querySelectorAll('[role="option"]')].some((el) => {
          const text = (el.innerText || el.textContent || '').replace(/\\s+/g, ' ').trim();
          return /^(Episode|Épisode|剧集)$/i.test(text);
        })`,
        15000,
        "Facebook Episode 类别列表项",
      ).catch(() => {
        warn("Episode 列表项未以标准 option 角色出现，将使用可见文字点击回退");
      });
      await jitter(options, 0.4);
      nodes = await api.interactiveNodes();
      const isEpisodeCategory = (name: string) => {
        const value = normalizedTitle(name);
        return (
          value === normalizedTitle("Episode") ||
          value === normalizedTitle("Épisode") ||
          value === normalizedTitle("剧集")
        );
      };
      const categoryOption = nodes.find(
        (node) => node.role === "option" && isEpisodeCategory(node.name),
      );
      let categorySelected = false;
      if (categoryOption) {
        log(`Facebook 类别过滤结果：${categoryOption.name}`);
        try {
          await api.action({
            kind: "click",
            ref: categoryOption.ref,
            humanize: true,
          });
          categorySelected = true;
          log(`已从类别列表选择：${categoryOption.name}`);
        } catch {
          categorySelected = await clickAnyVisibleTextCenter(api, [
            "Episode",
            "Épisode",
            "剧集",
          ]);
          if (categorySelected) log("已通过可见列表位置选择：Episode");
        }
      } else {
        categorySelected = await clickAnyVisibleTextCenter(api, [
          "Episode",
          "Épisode",
          "剧集",
        ]);
        if (categorySelected) log("已通过可见列表位置选择：Episode");
      }
      if (!categorySelected) {
        throw new AppError(
          "PAGE_CATEGORY_NOT_FOUND",
          "Facebook 类别列表中没有找到“Episode”",
        );
      }
      await api.waitForExpression(
        `(() => {
          const body = (document.body?.innerText || '').toLocaleLowerCase();
          const controls = [...document.querySelectorAll('button, [role="button"], [aria-label]')]
            .map((el) => (el.innerText || el.getAttribute('aria-label') || '').toLocaleLowerCase());
          return /episode added|épisode ajouté|剧集已添加/i.test(body) ||
            controls.some((text) => text.includes('remove episode') || text.includes('supprimer épisode'));
        })()`,
        30000,
        "Facebook Episode 类别已选中",
      );
      await jitter(options, 0.6);
    } else {
      throw new AppError("PAGE_CATEGORY_FIELD_NOT_FOUND", "创建主页页找不到类别字段");
    }
  }

  const createButtonCondition = `(() => {
    const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim().toLocaleLowerCase();
    const wanted = ['créer une page', 'create page', 'create a page', '创建主页', '创建公共主页'];
    return [...document.querySelectorAll('button, [role="button"], input[type="submit"]')].some((el) => {
      const text = clean(el.innerText || el.value || el.getAttribute('aria-label') || '');
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      const disabled =
        el.disabled ||
        el.getAttribute('aria-disabled') === 'true' ||
        style.pointerEvents === 'none';
      return !disabled && rect.width > 2 && rect.height > 2 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        Number(style.opacity || 1) >= 0.05 &&
        wanted.some((label) => text === label || text.includes(label));
    });
  })()`;
  await api.waitForExpression(
    createButtonCondition,
    FACEBOOK_AUTH_TIMEOUT_MS,
    `主页 ${draft.name} 创建按钮可点击`,
  );
  await clickFacebookWizardControl(
    api,
    ["Create a Page", "Créer une page", "Create Page", "创建主页", "创建公共主页"],
    "Facebook 创建主页按钮",
  );
  await completeFacebookPageCreationWizard(api, options);
  await api.waitForExpression(
    `!location.href.includes('/pages/create') ||
     /(Page créée|Page created|已创建|success|Félicitations|Congratulations)/i.test(document.body?.innerText || '')`,
    120000,
    `主页 ${draft.name} 创建完成`,
  );
  await jitter(options, 1.5);

  const pages = await discoverFacebookPages(api, options);
  const matched = pages.find((page) => normalizedTitle(page.name) === normalizedTitle(draft.name));
  if (matched) {
    await api.navigate(matched.url);
    await ensureFacebookPageManageMode(api, matched.name);
    await fillFacebookPageBio(api, cleanText(draft.bio || draft.sign), options);
    await fillFacebookPageLocation(api, matched, options);
    return matched;
  }

  const currentUrl = await api.url();
  if (/facebook\\.com\\//i.test(currentUrl) && !currentUrl.includes("/pages/")) {
    const created = { id: currentUrl, name: draft.name, url: currentUrl };
    await ensureFacebookPageManageMode(api, created.name);
    await fillFacebookPageBio(api, cleanText(draft.bio || draft.sign), options);
    await fillFacebookPageLocation(api, created, options);
    return created;
  }
  throw new AppError(
    "PAGE_CREATE_VERIFY_FAILED",
    `已提交主页“${draft.name}”，但无法从主页管理页确认创建结果`,
    currentUrl,
  );
}

async function ensureFiveDramaFacebookPages(
  api: PinchTabApi,
  pages: FacebookPage[],
  homepages: HomepageDraft[],
  pageTargetCount: number,
  options: CliOptions,
): Promise<FacebookPage[]> {
  const uniquePages = new Map<string, FacebookPage>();
  const seenNames = new Set<string>();
  for (const page of pages) {
    const nameKey = normalizedTitle(page.name);
    if (
      page.id &&
      page.name &&
      !uniquePages.has(page.id) &&
      !seenNames.has(nameKey)
    ) {
      uniquePages.set(page.id, page);
      seenNames.add(nameKey);
    }
  }
  const existing = [...uniquePages.values()];
  if (existing.length >= pageTargetCount) {
    log(`账号已有 ${existing.length} 个主页，无需补建`);
    return existing;
  }

  const missingCount = pageTargetCount - existing.length;
  const existingNames = new Set(existing.map((page) => normalizedTitle(page.name)));
  const drafts = shuffledHomepageDrafts(homepages, missingCount, existingNames);
  log(
    `账号当前只有 ${existing.length} 个主页，随机补建 ${missingCount} 个：${drafts
      .map((item) => item.name)
      .join(" / ")}`,
  );
  const created: FacebookPage[] = [];
  const knownPageNames = new Set(existing.map((page) => normalizedTitle(page.name)));
  for (const draft of drafts) {
    const page = await createOneFacebookPage(api, draft, options, knownPageNames);
    created.push(page);
    knownPageNames.add(normalizedTitle(page.name));
    await jitter(options, 2);
  }
  return [...existing, ...created];
}

async function clickPostOrNext(api: PinchTabApi): Promise<"published" | "next"> {
  const found = await findVisibleClickableByText(api, ["发布", "Post", "下一步", "Next"]);
  if (!found) {
    throw new AppError("PUBLISH_BUTTON_NOT_FOUND", "Facebook 发帖弹窗中找不到发布/下一步按钮");
  }
  const normalized = found.text.toLocaleLowerCase();
  await api.humanClick(found.selector);
  return /发布|post/.test(normalized) ? "published" : "next";
}

async function publishVideoToFacebookPage(
  api: PinchTabApi,
  page: FacebookPage,
  selection: DramaSelection,
  creative: DownloadedCreative,
  options: CliOptions,
): Promise<void> {
  log(`切换到主页并打开 Reels：${page.name}`);
  await switchFacebookPageThroughCreatePost(api, page, options);
  await api.waitForExpression(
    `document.readyState === 'complete' &&
     !!document.querySelector('[role="main"]') &&
     (document.body?.innerText || '').match(/Create reel|Créer un reel|创建 reel/i) !== null`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    `主页 ${page.name} Reels 页面`,
  );
  await jitter(options, 1);

  await clickFacebookWizardControl(
    api,
    ["Create reel", "Créer un reel", "创建 reel"],
    "主页 Create reel",
  );
  await api.waitForExpression(
    `!!document.querySelector('input[type="file"]')`,
    60000,
    "Facebook Reel 视频输入",
  );

  const fileSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const inputs = [...document.querySelectorAll('input[type="file"]')]
      .filter((el) => /video/i.test(el.getAttribute('accept') || ''));
    const video = inputs[inputs.length - 1];
    if (!video) return null;
    video.setAttribute('data-facebook-upload-target', 'reel-video');
    return '[data-facebook-upload-target="reel-video"]';
  })()`);
  if (!fileSelector) {
    throw new AppError("FACEBOOK_REEL_VIDEO_INPUT_NOT_FOUND", "Facebook Reel 找不到视频上传输入");
  }
  await api.setFileInputFilesViaCdp(fileSelector, creative.filePath);
  log(`已选择 Reel 视频：${path.basename(creative.filePath)}`);
  await api.waitForExpression(
    `location.pathname.includes('/reels/create') ||
     (document.body?.innerText || '').match(/Describe your reel|Décrivez votre reel|描述你的 reel/i) !== null`,
    300000,
    "Facebook Reel 编辑器",
  );
  await closeFacebookUploadPopupIfPresent(api);

  const descriptionSelector = await findControlSelector(
    api,
    ["Describe your reel", "Décrivez votre reel", "描述你的 reel"],
    "any",
    "document",
  ).catch(() => "");
  const descriptionFallback = '[contenteditable="true"][role="textbox"], textarea';
  const finalDescriptionSelector = descriptionSelector || descriptionFallback;
  await api.focusControl(finalDescriptionSelector);
  await api.typeHuman(
    finalDescriptionSelector,
    `${selection.promotionText}\n\n${selection.promotionLink || ""}`.trim(),
    options,
    true,
  );
  await jitter(options, 1.5);

  await clickFacebookWizardControl(
    api,
    ["Next", "Suivant", "下一步", "继续"],
    "Reel 描述下一步",
  );
  await api.waitForExpression(
    `[...document.querySelectorAll('[role="switch"], [role="checkbox"], button, [role="button"]')].some((el) =>
      /Add AI label|Ajouter un label IA|添加 AI 标签/i.test(
        el.innerText || el.getAttribute('aria-label') || ''
      )
    )`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook Reel AI 标签",
  );

  const aiLabelSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const el = [...document.querySelectorAll('[role="switch"], [role="checkbox"], button, [role="button"]')]
      .find((item) =>
        /Add AI label|Ajouter un label IA|添加 AI 标签/i.test(
          item.innerText || item.getAttribute('aria-label') || ''
        )
      );
    return el ? cssPath(el) : null;
  })()`);
  if (!aiLabelSelector) {
    throw new AppError("FACEBOOK_REEL_AI_LABEL_NOT_FOUND", "Facebook Reel 找不到 Add AI label");
  }
  await api.humanClick(aiLabelSelector);
  await api.waitForExpression(
    `(() => {
      const el = document.querySelector(${JSON.stringify(aiLabelSelector)});
      return el?.getAttribute('aria-checked') === 'true' ||
        el?.getAttribute('aria-pressed') === 'true' ||
        !!el?.querySelector('input:checked');
    })()`,
    30000,
    "Facebook Reel Add AI label 已选择",
  );
  log("Facebook Reel 已选择 Add AI label");

  const postNode = (await api.interactiveNodes()).find(
    (node) => node.role === "button" && /^(Post|Publier|发布)$/i.test(cleanText(node.name)),
  );
  if (postNode) {
    log(`Facebook 主页向导：${postNode.name}`);
    await api.action({ kind: "click", ref: postNode.ref, humanize: true });
  } else {
    await clickFacebookWizardControl(
      api,
      ["Post", "Publier", "发布"],
      "Reel 发布按钮",
    );
  }
  await sleep(3000);
  await dismissBrowserDialogIfPresent(api);

  await api.waitForExpression(
    `!location.pathname.includes('/reels/create') ||
     /Reel shared|Your reel was posted|已发布|Votre reel a été publié/i.test(document.body?.innerText || '')`,
    180000,
    `主页 ${page.name} Reel 发布成功`,
  );
  log(`主页 Reel 发布成功：${page.name}`);
  await jitter(options, 2);
}

interface FacebookPublishingBatchItem {
  selection: DramaSelection;
  creative: DownloadedCreative;
}

interface FacebookPublishingBatchFile {
  generatedAt: string;
  items: FacebookPublishingBatchItem[];
}

function facebookReelDescription(selection: DramaSelection): string {
  return `${selection.promotionText}\n\n${selection.promotionLink || ""}`.trim();
}

async function getMetaBusinessSuiteUrlForPage(
  api: PinchTabApi,
  page: FacebookPage,
): Promise<string> {
  await api.waitForExpression(
    `[...document.querySelectorAll('a[href]')].some((el) => {
      const text = (el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim();
      return /^Meta Business Suite$/i.test(text) &&
        /(?:business\\.facebook\\.com|facebook\\.com\\/latest\\/)/i.test(el.href || '');
    })`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    `Facebook 子主页 ${page.name} 的 Meta Business Suite 链接`,
  );
  const url = await api.evaluate<string | null>(`(() => {
    const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
    const link = [...document.querySelectorAll('a[href]')].find((el) => {
      const text = clean(el.innerText || el.getAttribute('aria-label'));
      return /^Meta Business Suite$/i.test(text) &&
        /(?:business\\.facebook\\.com|facebook\\.com\\/latest\\/)/i.test(el.href || '');
    });
    return link?.href || null;
  })()`);
  if (!url) {
    throw new AppError(
      "FACEBOOK_META_BUSINESS_SUITE_URL_NOT_FOUND",
      `子主页 ${page.name} 找不到 Meta Business Suite 链接`,
    );
  }
  return url;
}

async function openBulkUploadReelsComposer(api: PinchTabApi): Promise<void> {
  await api.waitForExpression(
    `document.readyState === 'complete' &&
     /Meta Business Suite/i.test(document.title) &&
     [...document.querySelectorAll('button, [role="button"]')].some((el) =>
       /^More$/i.test((el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim())
     )`,
    120_000,
    "Meta Business Suite 首页",
  );
  const moreSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
    const button = [...document.querySelectorAll('button, [role="button"]')].find(
      (el) => visible(el) && /^More$/i.test(clean(el.innerText || el.getAttribute('aria-label'))),
    );
    return button ? cssPath(button) : null;
  })()`);
  if (!moreSelector) {
    throw new AppError("META_BUSINESS_MORE_NOT_FOUND", "Meta Business Suite 找不到 More");
  }
  await api.action({ kind: "click", selector: moreSelector, mode: "dom" });
  await api.waitForExpression(
    `[...document.querySelectorAll('[role="menuitem"], button, [role="button"]')].some((el) =>
      /^Bulk upload reels$/i.test(
        (el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim()
      )
    )`,
    30_000,
    "Meta Business Suite More 下拉",
  );
  const bulkSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
    const item = [...document.querySelectorAll('[role="menuitem"], button, [role="button"]')]
      .find((el) => /^Bulk upload reels$/i.test(clean(el.innerText || el.getAttribute('aria-label'))));
    return item ? cssPath(item) : null;
  })()`);
  if (!bulkSelector) {
    throw new AppError(
      "META_BUSINESS_BULK_UPLOAD_NOT_FOUND",
      "Meta Business Suite More 下拉中找不到 Bulk upload reels",
    );
  }
  await api.action({ kind: "click", selector: bulkSelector, mode: "dom" }).catch((error) => {
    const message = (error as Error).message || "";
    if (
      !/unexpected page navigation|navigation_changed/i.test(message) &&
      (!(error instanceof PinchTabHttpError) || error.status !== 409)
    ) {
      throw error;
    }
  });
  await api.waitForExpression(
    `location.href.includes('bulk_upload_composer') &&
     [...document.querySelectorAll('button, [role="button"]')].some((el) =>
       /^Add videos$/i.test((el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim())
     )`,
    120_000,
    "Bulk upload reels 编辑器",
  );
}

async function openCrossPageReelsComposer(
  api: PinchTabApi,
  businessUrl: string,
): Promise<void> {
  await api.navigate(businessUrl);
  await api.waitForExpression(
    `document.readyState === 'complete' && /Meta Business Suite/i.test(document.title) &&
     [...document.querySelectorAll('button, [role="button"]')].some(
       (el) => /^More$/i.test((el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim())
     )`,
    120_000,
    "Meta Business Suite 跨主页入口",
  );
  const moreSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const button = [...document.querySelectorAll('button, [role="button"]')].find(
      (el) => /^More$/i.test((el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim()),
    );
    return button ? cssPath(button) : null;
  })()`);
  if (!moreSelector) {
    throw new AppError("META_CROSSPAGE_MORE_NOT_FOUND", "找不到 Business Suite More");
  }
  await api.action({ kind: "click", selector: moreSelector, mode: "dom" });
  await api.waitForExpression(
    `[...document.querySelectorAll('[role="menuitem"], button, [role="button"]')].some(
      (el) => /^Post reel across Pages$/i.test(
        (el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim()
      )
    )`,
    30_000,
    "Post reel across Pages 菜单",
  );
  const crossPageSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const item = [...document.querySelectorAll('[role="menuitem"], button, [role="button"]')]
      .find((el) => /^Post reel across Pages$/i.test(
        (el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim()
      ));
    return item ? cssPath(item) : null;
  })()`);
  if (!crossPageSelector) {
    throw new AppError(
      "META_CROSSPAGE_MENU_NOT_FOUND",
      "找不到 Post reel across Pages",
    );
  }
  await api.action({ kind: "click", selector: crossPageSelector, mode: "dom" }).catch((error) => {
    const message = (error as Error).message || "";
    if (
      !/unexpected page navigation|navigation_changed/i.test(message) &&
      (!(error instanceof PinchTabHttpError) || error.status !== 409)
    ) {
      throw error;
    }
  });
  await api.waitForExpression(
    `location.href.includes('reels_composer') &&
     [...document.querySelectorAll('button, [role="button"]')].some(
       (el) => /^Add Video$/i.test((el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim())
     ) &&
     [...document.querySelectorAll('[role="combobox"]')].some((el) =>
       (() => {
         let cursor = el;
         for (let depth = 0; cursor && depth < 8; depth++, cursor = cursor.parentElement) {
           const text = (cursor.innerText || '').replace(/\\s+/g, ' ').trim();
           if (/^Post to\\b/i.test(text)) return true;
         }
         return false;
       })()
     )`,
    120_000,
    "Post reel across Pages 编辑器",
  );
}

async function selectCrossPageTargets(
  api: PinchTabApi,
  pageNames: string[],
): Promise<void> {
  await api.waitForExpression(
    `[...document.querySelectorAll('[role="combobox"]')].some((el) =>
      (() => {
        let cursor = el;
        for (let depth = 0; cursor && depth < 8; depth++, cursor = cursor.parentElement) {
          const text = (cursor.innerText || '').replace(/\\s+/g, ' ').trim();
          if (/^Post to\\b/i.test(text)) return true;
        }
        return false;
      })()
    )`,
    60_000,
    "跨主页 Post to 选择器",
  );
  const comboSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const combo = [...document.querySelectorAll('[role="combobox"]')].find(
      (el) => {
        let cursor = el;
        for (let depth = 0; cursor && depth < 8; depth++, cursor = cursor.parentElement) {
          const text = (cursor.innerText || '').replace(/\\s+/g, ' ').trim();
          if (/^Post to\\b/i.test(text)) return true;
        }
        return false;
      },
    );
    return combo ? cssPath(combo) : null;
  })()`);
  if (!comboSelector) {
    throw new AppError("META_CROSSPAGE_TARGET_NOT_FOUND", "跨主页编辑器找不到 Post to");
  }
  await api.action({ kind: "click", selector: comboSelector, mode: "dom" });
  await api.waitForExpression(
    `!!document.querySelector('[role="listbox"]')`,
    30_000,
    "跨主页目标列表",
  );

  for (const pageName of pageNames) {
    const selected = await api.evaluate<boolean>(`(() => {
      const combo = document.querySelector(${JSON.stringify(comboSelector)});
      return !!combo && (
        (combo.innerText || '').includes(${JSON.stringify(pageName)}) ||
        String(combo.getAttribute('aria-label') || '').includes(${JSON.stringify(pageName)})
      );
    })()`);
    if (selected) continue;
    const optionSelector = await api.evaluate<string | null>(`(() => {
      ${cssPathFunction()}
      const option = [...document.querySelectorAll('[role="option"]')].find(
        (el) =>
          (el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim() ===
            ${JSON.stringify(pageName)} &&
          el.getAttribute('aria-disabled') !== 'true',
      );
      return option ? cssPath(option) : null;
    })()`);
    if (!optionSelector) {
      throw new AppError(
        "META_CROSSPAGE_TARGET_OPTION_NOT_FOUND",
        `跨主页目标列表找不到或无法选择：${pageName}`,
      );
    }
    await api.action({ kind: "click", selector: optionSelector, mode: "dom" });
    await api.waitForExpression(
      `(() => {
        const combo = document.querySelector(${JSON.stringify(comboSelector)});
        return !!combo && (combo.innerText || '').includes(${JSON.stringify(pageName)});
      })()`,
      15_000,
      `选择跨主页目标：${pageName}`,
    );
  }
  await api.action({ kind: "press", key: "Escape" }).catch(() => undefined);
  debug(`跨主页目标已选择：${pageNames.join(" / ")}`);
}

async function dismissCrossPageOverlays(api: PinchTabApi): Promise<void> {
  const closed = await api.evaluate<number>(`(() => {
    const clean = (value) => (value || '')
      .replace(/[\\u200b-\\u200d\\ufeff]/gi, '')
      .replace(/\\s+/g, ' ')
      .trim();
    const buttons = [...document.querySelectorAll('button, [role="button"]')]
      .filter((el) => /^(Close|关闭)$/i.test(clean(el.innerText || el.getAttribute('aria-label'))));
    let count = 0;
    for (const button of buttons) {
      let text = '';
      let cursor = button.parentElement;
      for (let depth = 0; cursor && depth < 10; depth++, cursor = cursor.parentElement) {
        text += ' ' + (cursor.innerText || '');
      }
      if (/All videos you post on Facebook are now reels|simplifying the way you create/i.test(text)) {
        button.click();
        count++;
      }
    }
    const markers = [
      /All videos you post on Facebook are now reels/i,
      /We're simplifying the way you create/i,
    ];
    const overlays = [...document.querySelectorAll('div, section')].filter((el) => {
      const text = clean(el.innerText);
      if (!markers.some((marker) => marker.test(text))) return false;
      if ([...el.children].some((child) => markers.some((marker) => marker.test(clean(child.innerText))))) {
        return false;
      }
      const rect = el.getBoundingClientRect();
      return rect.width > 1 && rect.height > 1;
    });
    for (const overlay of overlays) {
      overlay.style.display = 'none';
      count++;
    }
    return count;
  })()`).catch(() => 0);
  if (closed > 0) {
    log(`已关闭跨主页编辑器引导横幅：${closed} 个`);
    await sleep(800);
  }
}

async function waitForCrossPagePublishResult(
  api: PinchTabApi,
  page: FacebookPage,
): Promise<"dialog" | "navigation"> {
  const startedAt = Date.now();
  const deadline = startedAt + 300_000;
  let lastNoticeAt = startedAt;
  let submissionActiveLogged = false;
  while (Date.now() < deadline) {
    const state = await api.evaluateViaCdp<{
      dialog: boolean;
      leftComposer: boolean;
      publishing: boolean;
    }>(`(() => {
      const clean = (value) => String(value || '')
        .replace(/[\\u200b-\\u200d\\ufeff]/g, '')
        .replace(/\\s+/g, ' ')
        .trim();
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      };
      const dialogs = [...document.querySelectorAll(
        '[role="dialog"], [role="alertdialog"], [aria-modal="true"]'
      )].filter(visible);
      const dialog = dialogs.some((item) =>
        [...item.querySelectorAll('button, [role="button"]')].some((button) =>
          /^(done|terminé|terminer|完成|完成发布)$/i.test(
            clean(button.innerText || button.getAttribute('aria-label')),
          ),
        ) ||
        /Your reel across Pages is processing|Your reels were posted|Your reel was posted|Your reel is being shared|Posting your reel|Something went wrong|Couldn't share|Unable to share/i.test(
          clean(item.innerText),
        ),
      );
      const leftComposer =
        !location.pathname.includes('reels_composer') &&
        /^business\\.facebook\\.com$/i.test(location.hostname) &&
        document.readyState === 'complete';
      const publishing =
        /Publishing your post|Posting your reel|Your reel is being shared|Your reel across Pages is processing/i.test(
          clean(document.body?.innerText),
        );
      return { dialog, leftComposer, publishing };
    })()`).catch(() => ({
      dialog: false,
      leftComposer: false,
      publishing: false,
    }));
    if (state.dialog) return "dialog";
    if (state.leftComposer) return "navigation";

    const now = Date.now();
    if (state.publishing) {
      if (!submissionActiveLogged) {
        log("已进入发布处理中，等待结果");
        submissionActiveLogged = true;
      }
    }
    if (now - lastNoticeAt >= 30_000) {
      log(
        `发布处理中，已等待 ${Math.floor((now - startedAt) / 1000)} 秒`,
      );
      lastNoticeAt = now;
    }
    await sleep(1_000);
  }
  throw new AppError(
    "META_CROSSPAGE_PUBLISH_UNCERTAIN",
    `跨主页 Reel 点击 Share 后 5 分钟仍未完成（${page.name}）`,
    { page: page.name, url: await api.url().catch(() => "") },
  );
}

async function submitCrossPageReel(
  api: PinchTabApi,
  page: FacebookPage,
  onSubmitted?: () => Promise<void>,
): Promise<void> {
  let aiLabelHandled = false;
  for (let step = 0; step < 4; step++) {
    const shareLabels = [
      "share",
      "share now",
      "share reel",
      "post",
      "publish",
      "publier",
      "partager",
      "发布",
      "分享",
    ];
    const nextLabels = ["next", "suivant", "下一步", "继续", "continue"];
    await api.waitForExpression(
      `(() => {
        const shareLabels = ${JSON.stringify(shareLabels)};
        const nextLabels = ${JSON.stringify(nextLabels)};
        return [...document.querySelectorAll('button, [role="button"]')].some((el) => {
          const text = (el.innerText || el.getAttribute('aria-label') || '')
            .replace(/[\\u200b-\\u200d\\ufeff]/g, '')
            .replace(/\\s+/g, ' ')
            .trim()
            .toLowerCase();
          const rect = el.getBoundingClientRect();
          const isAction = nextLabels.includes(text) ||
            (shareLabels.includes(text) && rect.top >= innerHeight * 0.25);
          return isAction &&
            rect.width > 2 && rect.height > 2 &&
            !el.disabled && el.getAttribute('aria-disabled') !== 'true';
        });
      })()`,
      180_000,
      `跨主页 Reel 下一步可点击（${page.name}）`,
    );

    if (!aiLabelHandled) {
      const aiLabelSelector = await api.evaluate<string | null>(`(() => {
        ${cssPathFunction()}
        const control = [...document.querySelectorAll('[role="switch"], [role="checkbox"], button, [role="button"]')]
          .find((el) =>
            /Add AI label|Ajouter un label IA|添加 AI 标签/i.test(
              el.innerText || el.getAttribute('aria-label') || '',
            ),
          );
        if (!control) return null;
        const checked = control.getAttribute('aria-checked') === 'true' ||
          control.getAttribute('aria-pressed') === 'true' ||
          !!control.querySelector('input:checked');
        return checked ? 'CHECKED' : cssPath(control);
      })()`);
      if (aiLabelSelector && aiLabelSelector !== "CHECKED") {
        await api.action({ kind: "click", selector: aiLabelSelector, mode: "dom" }).catch(() => undefined);
        aiLabelHandled = true;
      } else if (aiLabelSelector === "CHECKED") {
        aiLabelHandled = true;
      }
    }

    const actionSelector = await api.evaluate<{
      selector: string;
      text: string;
      final: boolean;
      x: number;
      y: number;
    } | null>(`(() => {
      ${cssPathFunction()}
      const shareLabels = ${JSON.stringify(shareLabels)};
      const nextLabels = ${JSON.stringify(nextLabels)};
      const clean = (value) => String(value || '')
        .replace(/[\\u200b-\\u200d\\ufeff]/g, '')
        .replace(/\\s+/g, ' ')
        .trim();
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 2 && rect.height > 2 &&
          style.display !== 'none' && style.visibility !== 'hidden' &&
          style.opacity !== '0';
      };
      const dialogs = [...document.querySelectorAll(
        '[role="dialog"], [role="alertdialog"], [aria-modal="true"]'
      )].filter(visible);
      const activeDialog = dialogs[dialogs.length - 1];
      const controls = [...document.querySelectorAll('button, [role="button"]')]
        .filter((el) =>
          visible(el) &&
          !el.disabled &&
          el.getAttribute('aria-disabled') !== 'true' &&
          el.getAttribute('aria-current') !== 'step'
        );
      const allCandidates = controls.filter((el) => {
        const text = clean(el.innerText || el.getAttribute('aria-label')).toLowerCase();
        const rect = el.getBoundingClientRect();
        return nextLabels.includes(text) ||
          (shareLabels.includes(text) && rect.top >= innerHeight * 0.25);
      });
      const inDialog = activeDialog
        ? allCandidates.filter((el) => activeDialog.contains(el))
        : [];
      const candidates = inDialog.length > 0 ? inDialog : allCandidates;
      const backButtons = controls.filter(
        (el) => clean(el.innerText || el.getAttribute('aria-label')).toLowerCase() === 'back',
      );
      const actionScore = (el) => {
        const rect = el.getBoundingClientRect();
        const sharesRowWithBack = backButtons.some((back) => {
          const backRect = back.getBoundingClientRect();
          return Math.abs(backRect.top - rect.top) <= 24 &&
            backRect.right <= rect.left;
        });
        return (sharesRowWithBack ? 10000 : 0) +
          (rect.top >= innerHeight * 0.45 ? 1000 : 0) +
          rect.left +
          rect.top / 10;
      };
      const shares = candidates
        .filter((el) =>
          shareLabels.includes(
            clean(el.innerText || el.getAttribute('aria-label')).toLowerCase(),
          ),
        )
        .sort((left, right) => actionScore(right) - actionScore(left));
      const next = candidates
        .filter((el) =>
          nextLabels.includes(
            clean(el.innerText || el.getAttribute('aria-label')).toLowerCase(),
          ),
        )
        .sort((left, right) => actionScore(right) - actionScore(left));
      const button = shares[0] || next[0];
      return button
        ? (() => {
            const rect = button.getBoundingClientRect();
            return {
              selector: cssPath(button),
              text: clean(button.innerText || button.getAttribute('aria-label')),
              final: shares.length > 0,
              x: Math.round(rect.left + rect.width / 2),
              y: Math.round(rect.top + rect.height / 2),
            };
          })()
        : null;
    })()`);
    if (!actionSelector) {
      throw new AppError("META_CROSSPAGE_ACTION_NOT_FOUND", "跨主页 Reel 找不到下一步或发布按钮");
    }
    const actionLog = `跨主页 Reel 操作：${actionSelector.text} @ ${actionSelector.x},${actionSelector.y}（${page.name}）`;
    if (actionSelector.final) log(actionLog);
    else debug(actionLog);
    let clickError: unknown;
    try {
      await api.humanClick(actionSelector.selector);
    } catch (error) {
      if (!actionSelector.final) throw error;
      clickError = error;
    }
    if (actionSelector.final) {
      if (clickError) {
        throw new AppError(
          "META_CROSSPAGE_SHARE_CLICK_FAILED",
          `跨主页 Reel Share 点击后页面未进入发布状态（${page.name}）`,
          { selector: actionSelector.selector, error: (clickError as Error).message },
        );
      }
      log("已点击 Share（按钮已收到点击事件），等待发布结果");
      let resultMode: "dialog" | "navigation";
      try {
        resultMode = await waitForCrossPagePublishResult(api, page);
      } catch (error) {
        if (
          error instanceof AppError &&
          error.code === "META_CROSSPAGE_PUBLISH_UNCERTAIN"
        ) {
          throw error;
        }
        throw new AppError(
          "META_CROSSPAGE_PUBLISH_UNCERTAIN",
          `跨主页 Reel 点击 Share 后未确认发布结果：${(error as Error).message}`,
          {
            page: page.name,
            clickError:
              clickError instanceof Error
                ? clickError.message
                : String(clickError || ""),
          },
        );
      }
      if (resultMode === "navigation") {
        await onSubmitted?.();
        log("发布完成，页面已返回 Business Suite");
        await sleep(3_000);
        debug(`跨主页 Reel 发布成功：${page.name}`);
        return;
      }

      const resultState = await api.evaluate<string>(`(() => {
        const clean = (value) => String(value || '')
          .replace(/[\\u200b-\\u200d\\ufeff]/g, '')
          .replace(/\\s+/g, ' ')
          .trim();
        const visible = (el) => {
          const rect = el.getBoundingClientRect();
          const style = getComputedStyle(el);
          return rect.width > 1 && rect.height > 1 &&
            style.display !== 'none' && style.visibility !== 'hidden';
        };
        const dialogs = [...document.querySelectorAll(
          '[role="dialog"], [role="alertdialog"], [aria-modal="true"]'
        )].filter(visible);
        const text = dialogs.map((dialog) => clean(dialog.innerText)).join(' ');
        return /Something went wrong|Couldn't share|Unable to share|failed/i.test(text)
          ? 'error'
          : 'success';
      })()`);
      if (resultState === "error") {
        throw new AppError(
          "META_CROSSPAGE_PUBLISH_FAILED",
          `跨主页 Reel 发布失败，Facebook 返回错误弹窗（${page.name}）`,
          { page: page.name },
        );
      }
      log("发布确认弹窗已出现");
      await onSubmitted?.();

      // 结果弹窗中的 Done 是发布完成后的唯一退出动作。
      await api.waitForExpression(
        `(() => {
          const clean = (value) => String(value || '')
            .replace(/[\\u200b-\\u200d\\ufeff]/g, '')
            .replace(/\\s+/g, ' ')
            .trim();
          const isDone = (el) => {
            const rect = el.getBoundingClientRect();
            const style = getComputedStyle(el);
            return rect.width > 1 && rect.height > 1 &&
              style.display !== 'none' && style.visibility !== 'hidden' &&
              /^(done|terminé|terminer|完成|完成发布)$/i.test(clean(el.innerText || el.getAttribute('aria-label'))) &&
              !el.disabled && el.getAttribute('aria-disabled') !== 'true';
          };
          const dialogs = [...document.querySelectorAll(
            '[role="dialog"], [role="alertdialog"], [aria-modal="true"]'
          ]).filter((dialog) => {
            const rect = dialog.getBoundingClientRect();
            return rect.width > 1 && rect.height > 1;
          });
          const doneVisible = [...document.querySelectorAll(
            'button, [role="button"]'
          )].some(isDone);
          const text = clean(document.body?.innerText);
          const processing = dialogs.some((dialog) =>
            /Your reel across Pages is processing|Posting your reel|Your reel is being shared/i.test(
              clean(dialog.innerText),
            ),
          );
          const completed =
            /Your reels were posted|Your reel was posted|Your post was published|Reel shared|successfully shared/i.test(text);
          return doneVisible ||
            !location.pathname.includes('reels_composer') ||
            (completed && !processing);
        })()`,
        5_000,
        `跨主页 Reel Done 按钮出现（${page.name}）`,
      ).catch(() => undefined);
      const doneAction = await api.evaluate<{
        doneSelector: string;
        dialogSelector: string;
      } | null>(`(() => {
        ${cssPathFunction()}
        const clean = (value) => String(value || '')
          .replace(/[\\u200b-\\u200d\\ufeff]/g, '')
          .replace(/\\s+/g, ' ')
          .trim();
        const visible = (el) => {
          const rect = el.getBoundingClientRect();
          const style = getComputedStyle(el);
          return rect.width > 1 && rect.height > 1 &&
            style.display !== 'none' && style.visibility !== 'hidden';
        };
        const isDone = (el) => visible(el) &&
          /^(done|terminé|terminer|完成|完成发布)$/i.test(clean(el.innerText || el.getAttribute('aria-label'))) &&
          !el.disabled && el.getAttribute('aria-disabled') !== 'true';
        const dialogs = [...document.querySelectorAll(
          '[role="dialog"], [role="alertdialog"], [aria-modal="true"]'
        )].filter(visible);
        const inDialog = dialogs
          .flatMap((dialog) => [...dialog.querySelectorAll('button, [role="button"]')])
          .find(isDone);
        const anywhere = [...document.querySelectorAll('button, [role="button"]')]
          .find(isDone);
        const button = inDialog || anywhere;
        const dialog = button?.closest(
          '[role="dialog"], [role="alertdialog"], [aria-modal="true"]'
        ) || dialogs[0];
        return button && dialog
          ? {
              doneSelector: cssPath(button),
              dialogSelector: cssPath(dialog),
            }
          : null;
      })()`);
      if (!doneAction?.doneSelector || !doneAction.dialogSelector) {
        const completion = await api.evaluate<{
          leftComposer: boolean;
          completed: boolean;
          processing: boolean;
        }>(`(() => {
          const clean = (value) => String(value || '')
            .replace(/[\\u200b-\\u200d\\ufeff]/g, '')
            .replace(/\\s+/g, ' ')
            .trim();
          const visible = (el) => {
            const rect = el.getBoundingClientRect();
            const style = getComputedStyle(el);
            return rect.width > 1 && rect.height > 1 &&
              style.display !== 'none' && style.visibility !== 'hidden';
          };
          const dialogs = [...document.querySelectorAll(
            '[role="dialog"], [role="alertdialog"], [aria-modal="true"]'
          )].filter(visible);
          const text = clean(document.body?.innerText);
          return {
            leftComposer: !location.pathname.includes('reels_composer'),
            completed: /Your reels were posted|Your reel was posted|Your post was published|Reel shared|successfully shared/i.test(text),
            processing: dialogs.some((dialog) =>
              /Your reel across Pages is processing|Posting your reel|Your reel is being shared/i.test(
                clean(dialog.innerText),
              ),
            ),
          };
        })()`);
        if (completion.leftComposer || (completion.completed && !completion.processing)) {
          log("发布完成（结果弹窗自动关闭，无需点击 Done）");
          await sleep(3_000);
          debug(`跨主页 Reel 发布成功：${page.name}`);
          return;
        }
        warn(
          `发布已提交，但没有找到可点击的 Done，直接关闭发布标签页（${page.name}）`,
        );
        await sleep(3_000);
        return;
      }
      const { doneSelector, dialogSelector } = doneAction;
      debug(`点击跨主页 Reel 结果弹窗 Done（${page.name}）`);
      let doneError: unknown;
      try {
        await api.humanClick(doneSelector);
      } catch (error) {
        doneError = error;
        await api.dispatchPointerClick(doneSelector).catch(() => undefined);
      }
      const doneGone = await api.waitForExpression(
        `!(() => {
          const dialog = document.querySelector(${JSON.stringify(dialogSelector)});
          if (!dialog) return false;
          const rect = dialog.getBoundingClientRect();
          const style = getComputedStyle(dialog);
          return rect.width > 1 && rect.height > 1 &&
            style.display !== 'none' && style.visibility !== 'hidden';
        })()`,
        15_000,
        `跨主页 Reel Done 弹窗关闭（${page.name}）`,
      ).then(() => true).catch(() => false);
      if (!doneGone) {
        // 个别版本的 Done 只接受 DOM click。
        try {
          await api.action({ kind: "click", selector: doneSelector, mode: "dom" });
        } catch (error) {
          const message = (error as Error).message || "";
          if (
            !/unexpected page navigation|navigation_changed/i.test(message) &&
            (!(error instanceof PinchTabHttpError) || error.status !== 409)
          ) {
            throw error;
          }
        }
        await api.waitForExpression(
          `!(() => {
            const dialog = document.querySelector(${JSON.stringify(dialogSelector)});
            if (!dialog) return false;
            const rect = dialog.getBoundingClientRect();
            const style = getComputedStyle(dialog);
            return rect.width > 1 && rect.height > 1 &&
              style.display !== 'none' && style.visibility !== 'hidden';
          })()`,
          15_000,
          `跨主页 Reel Done 弹窗关闭（${page.name}）`,
        ).catch(() => {
          warn(
            `发布已提交，Done 弹窗未关闭，继续关闭发布标签页（${page.name}）：${
              doneError instanceof Error ? doneError.message : String(doneError || "")
            }`,
          );
        });
      }
      // Facebook 需要短暂时间完成弹窗退出和发布状态同步，之后再关闭标签页。
      await sleep(3_000);
      debug(`跨主页 Reel 发布成功：${page.name}`);
      return;
    }
    await sleep(1_000);
  }
  throw new AppError("META_CROSSPAGE_WIZARD_INCOMPLETE", "跨主页 Reel 向导超过四步仍未发布");
}

async function publishCrossPageItem(
  pageApi: PinchTabApi,
  targetPages: FacebookPage[],
  item: FacebookPublishingBatchItem,
  options: CliOptions,
  onSubmitted?: () => Promise<void>,
): Promise<void> {
  const primaryPage = targetPages[0];
  const { suiteApi, businessUrl } = await openBusinessSuiteHomeForPage(
    pageApi,
    primaryPage,
  );
  try {
    await openCrossPageReelsComposer(suiteApi, businessUrl);
    await selectCrossPageTargets(suiteApi, targetPages.map((page) => page.name));
    await dismissCrossPageOverlays(suiteApi);
    const addVideoSelector = await suiteApi.evaluate<string | null>(`(() => {
      ${cssPathFunction()}
      const button = [...document.querySelectorAll('button, [role="button"]')].find(
        (el) => /^Add Video$/i.test(
          (el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim(),
        ),
      );
      return button ? cssPath(button) : null;
    })()`);
    if (!addVideoSelector) {
      throw new AppError("META_CROSSPAGE_ADD_VIDEO_NOT_FOUND", "找不到 Add Video");
    }
    await dismissCrossPageOverlays(suiteApi);
    // PinchTab /upload 对单个文件有 5MB 上限，视频改用 CDP 直接写入文件输入框，
    // 与旧版 Bulk upload reels 的做法保持一致。
    const videoInputSelector = await suiteApi.evaluate<string | null>(`(() => {
      ${cssPathFunction()}
      const inputs = [...document.querySelectorAll('input[type="file"]')]
        .filter((el) => /video/i.test(el.getAttribute('accept') || ''));
      const input = inputs[inputs.length - 1];
      if (!input) return null;
      input.setAttribute('data-facebook-upload-target', 'crosspage-video');
      return '[data-facebook-upload-target="crosspage-video"]';
    })()`);
    log(`上传视频：${path.basename(item.creative.filePath)}`);
    if (videoInputSelector) {
      await suiteApi.setFileInputFilesViaCdp(videoInputSelector, item.creative.filePath);
    } else {
      const uploaded = await suiteApi.setFileInputFilesViaCdpDom(item.creative.filePath);
      if (!uploaded) {
        await suiteApi.setFileInputFilesViaNativeChooser(
          addVideoSelector,
          item.creative.filePath,
        );
      }
    }
    await suiteApi.waitForExpression(
      `(() => {
        const nextReady = [...document.querySelectorAll('button, [role="button"]')].some(
          (el) => /^Next$/i.test((el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim()) &&
            !el.disabled && el.getAttribute('aria-disabled') !== 'true'
        );
        return nextReady;
      })()`,
      900_000,
      "跨主页 Reel 视频上传完成",
    );
    log("视频上传完成，填写描述");
    await sleep(1_000);
    await fillBulkUploadDescription(
      suiteApi,
      0,
      facebookReelDescription(item.selection),
    );
    log("视频描述已填写");
    await suiteApi.waitForExpression(
      `(() => {
        const text = (document.body?.innerText || '')
          .replace(/\\s+/g, ' ')
          .trim();
        const checking =
          /Checking for copyrighted content|Checking copyright|Vérification des droits d'auteur|版权检查中|正在检查版权/i.test(text);
        const passed =
          /Your video is safe to publish|No copyright issues were found|Aucun problème de droits d'auteur|视频可安全发布|未发现版权问题|版权检查通过/i.test(text);
        return passed && !checking;
      })()`,
      600_000,
      `跨主页 Reel 版权检测通过（${primaryPage.name}）`,
    );
    log("版权检测已通过");
    await submitCrossPageReel(suiteApi, primaryPage, onSubmitted);
  } finally {
    await suiteApi.close().catch(() => undefined);
  }
}

async function completeBulkUploadPublication(
  api: PinchTabApi,
  page: FacebookPage,
): Promise<void> {
  await api.waitForExpression(
    `!location.href.includes('bulk_upload_composer') ||
     [...document.querySelectorAll('button, [role="button"]')].some((el) => {
       const text = (el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim();
       const rect = el.getBoundingClientRect();
       return /^(Done|Terminé|完成)$/i.test(text) &&
         rect.width > 2 && rect.height > 2 &&
         !el.disabled && el.getAttribute('aria-disabled') !== 'true';
     })`,
    300_000,
    `Bulk upload reels 发布完成弹窗（${page.name}）`,
  );
  const doneSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 2 && rect.height > 2 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
    const button = [...document.querySelectorAll('button, [role="button"]')].find(
      (el) => visible(el) &&
        /^(Done|Terminé|完成)$/i.test(clean(el.innerText || el.getAttribute('aria-label'))) &&
        !el.disabled && el.getAttribute('aria-disabled') !== 'true',
    );
    return button ? cssPath(button) : null;
  })()`);
  if (!doneSelector) {
    if (!(await api.url()).includes("bulk_upload_composer")) return;
    throw new AppError(
      "META_BUSINESS_BULK_DONE_NOT_FOUND",
      `Bulk upload reels 发布完成弹窗找不到 Done：${page.name}`,
    );
  }
  log(`点击 Bulk upload reels 发布完成弹窗 Done：${page.name}`);
  await api.action({ kind: "click", selector: doneSelector, mode: "dom" });
  await sleep(3_000);
}

async function fillBulkUploadDescription(
  api: PinchTabApi,
  index: number,
  description: string,
): Promise<void> {
  for (let attempt = 1; attempt <= 4; attempt++) {
    const state = await api.evaluate<{
      selector: string;
      text: string;
    } | null>(`(() => {
      ${cssPathFunction()}
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      };
      const editors = [...document.querySelectorAll(
        '[contenteditable="true"][role="textbox"], textarea[aria-label*="Write into the dialogue box"]'
      )].filter(visible);
      const editor = editors[${index}];
      return editor
        ? { selector: cssPath(editor), text: String(editor.innerText || editor.value || '') }
        : null;
    })()`);
    if (!state) {
      await sleep(1_000);
      continue;
    }
    if (normalizedTitle(state.text).includes(normalizedTitle(description))) {
      return;
    }
    await api.clickCenter(state.selector);
    await api.focusControl(state.selector);
    await api.action({ kind: "press", key: "ctrl+a" }).catch(() => undefined);
    await api.insertTextViaCdp(description);
    for (let poll = 0; poll < 20; poll++) {
      await sleep(200);
      const actual = await api.evaluate<string | null>(`(() => {
        const visible = (el) => {
          const rect = el.getBoundingClientRect();
          const style = getComputedStyle(el);
          return rect.width > 1 && rect.height > 1 &&
            style.display !== 'none' && style.visibility !== 'hidden';
        };
        const editors = [...document.querySelectorAll(
          '[contenteditable="true"][role="textbox"], textarea[aria-label*="Write into the dialogue box"]'
        )].filter(visible);
        const editor = editors[${index}];
        return editor ? String(editor.innerText || editor.value || '') : null;
      })()`).catch(() => null);
      if (actual && normalizedTitle(actual).includes(normalizedTitle(description))) {
        return;
      }
    }
    const actualText = await api.evaluate<string | null>(`(() => {
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        return rect.width > 1 && rect.height > 1;
      };
      const editor = [...document.querySelectorAll(
        '[contenteditable="true"][role="textbox"], textarea[aria-label*="Write into the dialogue box"]'
      )].filter(visible)[${index}];
      return editor ? String(editor.innerText || editor.value || '') : null;
    })()`).catch(() => null);
    warn(
      `Bulk upload 第 ${index + 1} 条描述写入后丢失，重新填写（${attempt}/4），实际内容：${JSON.stringify(
        actualText?.slice(0, 160),
      )}`,
    );
    await sleep(1_000);
  }
  throw new AppError(
    "META_BUSINESS_BULK_DESCRIPTION_NOT_SET",
    `Bulk upload reels 第 ${index + 1} 条视频描述连续四次写入失败`,
  );
}

async function openBusinessSuiteHomeForPage(
  pageApi: PinchTabApi,
  page: FacebookPage,
): Promise<{ suiteApi: PinchTabApi; businessUrl: string }> {
  log(`打开发布页（${page.name}）`);
  await pageApi.navigate(page.url);
  await pageApi.waitForExpression(
    `document.readyState === 'complete' && !!document.querySelector('[role="main"]')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    `Facebook 子主页 ${page.name}`,
  );
  await ensureFacebookPageManageMode(pageApi, page.name).catch((error) => {
    debug(`页面内切换主页身份未完成 ${page.name}：${(error as Error).message}`);
  });
  let pageText = await pageApi.bodyText();
  let active = pageText.includes(page.name) &&
    /Manage Page|Business Dashboard/i.test(pageText) &&
    !new RegExp(
      `Switch into ${page.name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}'?s? Page`,
      "i",
    ).test(pageText);
  if (!active) {
    await openFacebookProfileMenu(pageApi);
    await selectFacebookProfileInSwitcher(pageApi, page.name);
    await pageApi.waitForNetworkIdle(20_000).catch(() => undefined);
    await verifyFacebookActiveProfile(pageApi, page.name);
    await pageApi.navigate(page.url);
    await pageApi.waitForExpression(
      `document.readyState === 'complete' && !!document.querySelector('[role="main"]')`,
      FACEBOOK_AUTH_TIMEOUT_MS,
      `Facebook 子主页 ${page.name}`,
    );
    await useFacebookPageIfPrompted(pageApi, page.name);
    pageText = await pageApi.bodyText();
    active =
      pageText.includes(page.name) &&
      !new RegExp(
        `Switch into ${page.name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}'?s? Page`,
        "i",
      ).test(pageText);
    if (!active) {
      throw new AppError(
        "FACEBOOK_PAGE_MANAGE_MODE_NOT_ACTIVE",
        `未能进入子主页 ${page.name} 的管理身份`,
      );
    }
  } else {
    debug(`当前已是目标主页管理身份，跳过身份切换：${page.name}`);
  }
  const businessUrl = await getMetaBusinessSuiteUrlForPage(pageApi, page);
  const suiteApi = await pageApi.openTab(businessUrl);
  await suiteApi.waitForExpression(
    `document.readyState === 'complete' && /Meta Business Suite/i.test(document.title)`,
    120_000,
    `Meta Business Suite 首页（${page.name}）`,
  );
  return { suiteApi, businessUrl };
}

async function openBusinessSuiteBulkTabForPage(
  pageApi: PinchTabApi,
  page: FacebookPage,
): Promise<PinchTabApi> {
  const { suiteApi } = await openBusinessSuiteHomeForPage(pageApi, page);
  try {
    await openBulkUploadReelsComposer(suiteApi);
    return suiteApi;
  } catch (error) {
    await suiteApi.close().catch(() => undefined);
    throw error;
  }
}

async function publishFacebookBatchToPage(
  pageApi: PinchTabApi,
  page: FacebookPage,
  batch: FacebookPublishingBatchItem[],
  options: CliOptions,
  preopenedSuiteApi?: PinchTabApi,
): Promise<void> {
  log(`准备批量发布：${page.name}`);
  const suiteApi =
    preopenedSuiteApi || await openBusinessSuiteBulkTabForPage(pageApi, page);
  try {
    log(
      preopenedSuiteApi
        ? `并行使用已打开的 Business Suite tab：${page.name}`
        : `Business Suite 批量上传页已就绪：${page.name}`,
    );
    const fileSelector = await suiteApi.evaluate<string | null>(`(() => {
      ${cssPathFunction()}
      const input = [...document.querySelectorAll('input[type="file"]')]
        .find((el) => el.multiple && /video/i.test(el.accept || ''));
      return input ? cssPath(input) : null;
    })()`);
    if (!fileSelector) {
      throw new AppError(
        "META_BUSINESS_BULK_VIDEO_INPUT_NOT_FOUND",
        "Bulk upload reels 找不到多视频文件输入",
      );
    }
    const filePaths = batch.map((item) => item.creative.filePath);
    log(`批量选择 ${filePaths.length} 个视频：${page.name}`);
    await suiteApi.setFileInputFilesViaCdp(fileSelector, filePaths);
    await suiteApi.waitForExpression(
      `(() => {
        const editors = [...document.querySelectorAll(
          '[contenteditable="true"][role="textbox"], textarea[aria-label*="Write into the dialogue box"]'
        )].filter((el) => {
          const rect = el.getBoundingClientRect();
          return rect.width > 1 && rect.height > 1;
        });
        return editors.length >= ${batch.length};
      })()`,
      900_000,
      `Bulk upload reels 加载 ${batch.length} 个视频`,
    );

    log(`等待全部视频上传完成且版权检查通过后再填写描述：${page.name}`);
    const copyrightDeadline = Date.now() + 600_000;
    let lastCopyrightReminder = Date.now();
    for (;;) {
      const status = await suiteApi.evaluate<{
        safeCount: number;
        uploadedCount: number;
        checking: boolean;
        issuesFound: boolean;
      }>(`(() => {
        const text = document.body?.innerText || '';
        const expectedFiles = ${JSON.stringify(
          batch.map((item) => path.basename(item.creative.filePath)),
        )};
        const uploadedCount = expectedFiles.filter((name) => text.includes(name)).length;
        const safeCount = Math.max(
          (text.match(/Your reel is safe to publish/gi) || []).length,
          (text.match(/No copyright issues were found/gi) || []).length,
          (text.match(/Aucun problème de droits d'auteur/gi) || []).length,
        );
        const checking = /Checking for copyrighted content|Vérification des droits d'auteur|版权检查中/i.test(text);
        const issuesFound =
          /Your reel may be blocked|Copyright issue found|Copyrighted content found|Action required for copyright/i.test(text);
        return { safeCount, uploadedCount, checking, issuesFound };
      })()`);
      if (status.issuesFound) {
        throw new AppError(
          "META_BUSINESS_COPYRIGHT_CHECK_FAILED",
          `Bulk upload reels 版权检查未通过：${page.name}`,
        );
      }
      if (
        !status.checking &&
        status.uploadedCount >= batch.length &&
        status.safeCount >= batch.length
      ) {
        log(
          `Bulk upload 上传成功且版权检查通过 ${batch.length}/${batch.length}：${page.name}`,
        );
        break;
      }
      if (Date.now() >= copyrightDeadline) {
        throw new AppError(
          "META_BUSINESS_COPYRIGHT_CHECK_TIMEOUT",
          `等待 Bulk upload reels 版权检查通过超时：${page.name}`,
        );
      }
      if (Date.now() - lastCopyrightReminder >= 30_000) {
        log(
          `等待版权检查：${page.name}，已通过 ${Math.min(status.safeCount, batch.length)}/${batch.length}`,
        );
        lastCopyrightReminder = Date.now();
      }
      await sleep(1_000);
    }
    for (let index = 0; index < batch.length; index++) {
      await fillBulkUploadDescription(
        suiteApi,
        index,
        facebookReelDescription(batch[index].selection),
      );
      log(`Bulk upload 描述已确认 ${index + 1}/${batch.length}：${page.name}`);
      await jitter(options, 0.15);
    }
    await suiteApi.waitForExpression(
      `(() => {
        const expected = ${JSON.stringify(
          batch.map((item) => normalizedTitle(facebookReelDescription(item.selection))),
        )};
        const normalize = (value) =>
          String(value || '').normalize('NFKC').toLocaleLowerCase('en-US').replace(/\\s+/g, ' ').trim();
        const editors = [...document.querySelectorAll(
          '[contenteditable="true"][role="textbox"], textarea[aria-label*="Write into the dialogue box"]'
        )].filter((el) => {
          const rect = el.getBoundingClientRect();
          return rect.width > 1 && rect.height > 1;
        });
        return editors.length >= expected.length &&
          expected.every((text, index) => normalize(editors[index]?.innerText || editors[index]?.value).includes(text));
      })()`,
      5_000,
      `Bulk upload reels 描述保持完成（${page.name}）`,
    );
    await suiteApi.waitForExpression(
      `(() => {
        const text = document.body?.innerText || '';
        const safeCount = Math.max(
          (text.match(/Your reel is safe to publish/gi) || []).length,
          (text.match(/No copyright issues were found/gi) || []).length,
          (text.match(/Aucun problème de droits d'auteur/gi) || []).length,
        );
        const checking = /Checking for copyrighted content|Vérification des droits d'auteur|版权检查中/i.test(text);
        const expectedFiles = ${JSON.stringify(
          batch.map((item) => path.basename(item.creative.filePath)),
        )};
        const uploadedCount = expectedFiles.filter((name) => text.includes(name)).length;
        return !checking && uploadedCount >= ${batch.length} && safeCount >= ${batch.length};
      })()`,
      120_000,
      `Bulk upload reels 发布前版权检查再次确认（${page.name}）`,
    );

    const publishReady = `(() => [...document.querySelectorAll('button, [role="button"]')].some((el) => {
      const text = (el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim();
      const rect = el.getBoundingClientRect();
      return /^Publish$/i.test(text) && rect.width > 2 && rect.height > 2 &&
        !el.disabled && el.getAttribute('aria-disabled') !== 'true';
    }))()`;
    await suiteApi.waitForExpression(
      publishReady,
      180_000,
      `Bulk upload reels Publish 可点击（${page.name}）`,
    );
    const publishSelector = await suiteApi.evaluate<string | null>(`(() => {
      ${cssPathFunction()}
      const button = [...document.querySelectorAll('button, [role="button"]')].find((el) => {
        const text = (el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim();
        const rect = el.getBoundingClientRect();
        return /^Publish$/i.test(text) && rect.width > 2 && rect.height > 2 &&
          !el.disabled && el.getAttribute('aria-disabled') !== 'true';
      });
      return button ? cssPath(button) : null;
    })()`);
    if (!publishSelector) {
      throw new AppError(
        "META_BUSINESS_BULK_PUBLISH_NOT_FOUND",
        "Bulk upload reels 找不到可点击的 Publish",
      );
    }
    log(`发布 ${batch.length} 条 Reel：${page.name}`);
    await suiteApi.action({ kind: "click", selector: publishSelector, mode: "dom" }).catch((error) => {
      const message = (error as Error).message || "";
      if (
        !/unexpected page navigation|navigation_changed/i.test(message) &&
        (!(error instanceof PinchTabHttpError) || error.status !== 409)
      ) {
        throw error;
      }
    });
    await dismissBrowserDialogIfPresent(suiteApi);
    await completeBulkUploadPublication(suiteApi, page);
    await suiteApi.close();
    log(`批量 Reel 发布成功并关闭 Business Suite tab：${page.name}`);
  } catch (error) {
    warn(`批量 Reel 发布失败并关闭 Business Suite tab：${page.name}`);
    await suiteApi.close().catch(() => undefined);
    throw error;
  }
}

async function loadPublishState(): Promise<PublishStateFile> {
  if (!(await fileExists(PUBLISH_STATE_PATH))) return { published: {} };
  return readJson<PublishStateFile>(PUBLISH_STATE_PATH).catch(() => ({ published: {} }));
}

function publishKey(title: string, username: string, pageId: string): string {
  return createHash("sha1")
    .update(`${normalizedTitle(title)}|${username}|${pageId}`)
    .digest("hex");
}

async function appendPublishedTitle(title: string): Promise<void> {
  const published = await readJson<unknown>(PUBLISHED_PATH);
  const list = Array.isArray(published) ? published.filter((item) => typeof item === "string") : [];
  if (!list.some((item) => normalizedTitle(item) === normalizedTitle(title))) {
    list.push(title);
    await writeJsonAtomic(PUBLISHED_PATH, list);
    await appendFile(path.join(LOG_DIR, "published.log"), `${new Date().toISOString()}\t${title}\n`);
  }
}

async function prepareFacebookPagesForPublishing(
  profileManager: ProfileManager,
  accounts: AccountsFile,
  homepages: HomepageDraft[],
  pageTargetCount: number,
  options: CliOptions,
): Promise<Map<string, FacebookPage[]>> {
  const prepared = new Map<string, FacebookPage[]>();
  for (const account of accounts.facebook) {
    const profileName =
      `facebook-${account.username}`.replace(/[^a-zA-Z0-9_.-]/g, "-").slice(0, 60);
    const profile = await profileManager.ensureProfile(
      profileName,
      `Facebook automation for ${account.username}`,
      account.profileId,
    );
    if (account.profileId !== profile.id) {
      await saveFacebookProfileId(ACCOUNTS_PATH, account.username, profile.id);
      account.profileId = profile.id;
    }
    const api = await profileManager.startProfile(profile);
    await ensureFacebookLogin(api, account, options);
    profileManager.markFacebookAuthenticated(profile.id);
    await saveFacebookProfileId(ACCOUNTS_PATH, account.username, profile.id);
    debug(`Facebook 账号 ${account.username} 已绑定 profile ${profile.id}`);

    const configured =
      account.homepages
        ?.map((item, index) => ({
          id: cleanText(item.id || item.url || `configured-${index + 1}`),
          name: cleanText(item.name),
          url: cleanText(item.url || ""),
        }))
        .filter((item) => item.name && item.url) || [];
    let discovered = await discoverFacebookPages(api, options).catch((error) => {
      if (!configured.length) throw error;
      warn(`读取主页管理页失败，继续使用 accounts.json 中的主页：${(error as Error).message}`);
      return [] as FacebookPage[];
    });
    const pagesCache = (await fileExists(FACEBOOK_PAGES_CACHE_PATH))
      ? await readJson<Record<string, FacebookPage[]>>(FACEBOOK_PAGES_CACHE_PATH).catch(
          () => ({} as Record<string, FacebookPage[]>),
        )
      : {};
    if (discovered.length > 0) {
      pagesCache[account.username] = discovered;
      await writeJsonAtomic(FACEBOOK_PAGES_CACHE_PATH, pagesCache);
    } else if (pagesCache[account.username]?.length) {
      warn(`主页发现结果为空，复用缓存中的 ${pagesCache[account.username].length} 个主页`);
      discovered = pagesCache[account.username];
    }
    if (!configured.length && discovered.length === 0) {
      const emptyStateConfirmed = await api.evaluate<boolean>(`(() => {
        const visible = (el) => {
          const rect = el.getBoundingClientRect();
          const style = getComputedStyle(el);
          return rect.width > 1 && rect.height > 1 &&
            style.display !== 'none' && style.visibility !== 'hidden';
        };
        const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
        const hasManageHeading = [...document.querySelectorAll('*')].some(
          (el) => visible(el) && /^(Pages you manage|Pages que vous gérez|你管理的主页)$/i.test(
            clean(el.innerText),
          ),
        );
        const hasPageLink = [...document.querySelectorAll('a[href]')].some((el) => {
          const href = el.href || '';
          return /\\/profile\\.php\\?id=\\d+/i.test(href) ||
            /\\/pages\\/(?!create\\/?$|creation\\/?$)[^/]+\\/?$/i.test(
              new URL(href, location.href).pathname,
            );
        });
        const loading = [
          ...document.querySelectorAll(
            '[aria-busy="true"], [role="progressbar"], [class*="skeleton"], [class*="Skeleton"]',
          ),
        ].some(visible);
        return hasManageHeading && !hasPageLink && !loading;
      })()`).catch(() => false);
      if (!emptyStateConfirmed) {
        throw new AppError(
          "FACEBOOK_PAGES_DISCOVERY_EMPTY",
          "Facebook 主页发现结果为 0，且无法确认是空账号。为避免重复创建，已停止补建；请检查 Pages 页面后重试。",
        );
      }
      log("已确认 Facebook 新版 Pages 空列表，继续创建缺失的主页");
    }
    const pages = await ensureFiveDramaFacebookPages(
      api,
      [...configured, ...discovered],
      homepages,
      pageTargetCount,
      options,
    );
    if (pages.length < pageTargetCount) {
      throw new AppError(
        "FACEBOOK_PAGES_INCOMPLETE",
        `账号 ${account.username} 主页预检未完成：需要 ${pageTargetCount} 个，实际 ${pages.length} 个`,
      );
    }
    const homepageOrder = new Map(
      homepages.map((item, index) => [normalizedTitle(item.name), index]),
    );
    const orderedPages = [...pages].sort((left, right) => {
      const leftOrder = homepageOrder.get(normalizedTitle(left.name)) ?? Number.MAX_SAFE_INTEGER;
      const rightOrder = homepageOrder.get(normalizedTitle(right.name)) ?? Number.MAX_SAFE_INTEGER;
      return leftOrder - rightOrder || left.name.localeCompare(right.name);
    });
    log(
      `主页准备完成（${pages.length}）：${orderedPages
        .map((page) => page.name)
        .join(" / ")}`,
    );
    prepared.set(account.username, orderedPages);
  }
  return prepared;
}

async function runFacebookPublishing(
  runtime: PinchTabRuntime,
  manager: PinchTabApi,
  profileManager: ProfileManager,
  accounts: AccountsFile,
  homepages: HomepageDraft[],
  preparedPagesByAccount: Map<string, FacebookPage[]>,
  batch: FacebookPublishingBatchItem[],
  options: CliOptions,
  accountFilter?: string,
  appendPublished = true,
): Promise<void> {
  if (!options.confirmPublish) {
    throw new AppError(
      "PUBLISH_CONFIRMATION_REQUIRED",
      "已完成素材准备。主页创建和 Facebook 发布属于外部副作用，请确认后加 --yes 重跑。",
      {
        selectedDramas: batch.map((item) => item.selection.title),
        downloadedVideos: batch.map((item) => item.creative.filePath),
      },
    );
  }

  const state = await loadPublishState();
  let completed = true;
  const failures: Array<Record<string, unknown>> = [];

  const selectedAccounts = accountFilter
    ? accounts.facebook.filter((account) => account.username === accountFilter)
    : accounts.facebook;
  if (selectedAccounts.length === 0) {
    throw new AppError(
      "FACEBOOK_WORKER_ACCOUNT_NOT_FOUND",
      `accounts.json 中找不到 Facebook 账号 ${accountFilter}`,
    );
  }

  for (const [accountIndex, account] of selectedAccounts.entries()) {
    let api: PinchTabApi | undefined;
    try {
      const profileName =
        `facebook-${account.username}`.replace(/[^a-zA-Z0-9_.-]/g, "-").slice(0, 60);
      const profile = await profileManager.ensureProfile(
        profileName,
        `Facebook automation for ${account.username}`,
        account.profileId,
      );
      if (account.profileId !== profile.id) {
        await saveFacebookProfileId(ACCOUNTS_PATH, account.username, profile.id);
        const updated = await readJson<AccountsFile>(ACCOUNTS_PATH);
        account.profileId = updated.facebook.find(
          (item) => item.username === account.username,
        )?.profileId;
      }
      debug(`Facebook profile：${profile.id}（${account.username}）`);

      api = await profileManager.startProfile(profile);
      if (!profileManager.isFacebookAuthenticated(profile.id)) {
        await ensureFacebookLogin(api, account, options);
        profileManager.markFacebookAuthenticated(profile.id);
      } else {
        debug(`复用已验证的 Facebook 登录态：${account.username}`);
      }
      await saveFacebookProfileId(ACCOUNTS_PATH, account.username, profile.id);
      debug(`Facebook 账号 ${account.username} 已绑定 profile ${profile.id}`);

      const pages = preparedPagesByAccount.get(account.username);
      if (!pages?.length) {
        throw new AppError(
          "FACEBOOK_PAGES_NOT_PREPARED",
          `账号 ${account.username} 尚未完成主页预检`,
        );
      }

      const currentTab = await api.request<{ tabId?: string }>("/url", {
        timeoutMs: 5000,
        retries: 0,
      }).catch(() => undefined);
      const pageApi = currentTab?.tabId ? api.withTab(currentTab.tabId) : api;
      const pendingPages = pages
        .map((page) => ({
          page,
          pending: batch.filter(
            (item) => !state.published[publishKey(item.selection.title, account.username, page.id)],
          ),
        }))
        .filter((entry) => entry.pending.length > 0);
      if (pendingPages.length === 0) {
        log(`账号 ${account.username} 的全部主页均已完成`);
        continue;
      }

      const pendingItems = batch.filter((item) =>
        pendingPages.some((entry) => entry.pending.includes(item)),
      );
      for (const [itemIndex, item] of pendingItems.entries()) {
        const targetPages = pendingPages
          .filter((entry) => entry.pending.includes(item))
          .map((entry) => entry.page);
        if (targetPages.length === 0) continue;
        section(
          `视频 ${itemIndex + 1}/${pendingItems.length}：${item.selection.title}`,
        );
        log(
          `目标主页：${targetPages
            .map((page) => page.name)
            .join(" / ")}`,
        );
        try {
          let markedSubmitted = false;
          const markSubmitted = async (): Promise<void> => {
            if (markedSubmitted) return;
            markedSubmitted = true;
            for (const page of targetPages) {
              state.published[
                publishKey(item.selection.title, account.username, page.id)
              ] = {
                publishedAt: new Date().toISOString(),
                title: item.selection.title,
              };
            }
            await writeJsonAtomic(PUBLISH_STATE_PATH, state);
            log(`视频已提交并写入发布状态：${item.selection.title}`);
          };
          await publishCrossPageItem(
            pageApi,
            targetPages,
            item,
            options,
            markSubmitted,
          );
          await markSubmitted();
          log(
            `视频完成 ${itemIndex + 1}/${pendingItems.length}：${item.selection.title}`,
          );
        } catch (error) {
          const crossPageUncertain =
            error instanceof AppError &&
            error.code === "META_CROSSPAGE_PUBLISH_UNCERTAIN";
          completed = false;
          if (isFacebookHumanVerificationTimeout(error)) {
            await saveFacebookNeedVerify(ACCOUNTS_PATH, account.username, true).catch(
              () => undefined,
            );
          }
          failures.push({
            account: account.username,
            page: targetPages.map((page) => page.name),
            error: (error as Error).message,
            crossPageUncertain,
          });
          warn(
            `素材发布失败 ${item.selection.title}：${targetPages
              .map((page) => page.name)
              .join(" / ")} ${(error as Error).message}`,
          );
        }
        await jitter(options, 1.5);
      }
    } catch (error) {
      completed = false;
      if (isFacebookHumanVerificationTimeout(error)) {
        await saveFacebookNeedVerify(ACCOUNTS_PATH, account.username, true).catch(
          (updateError) => {
            warn(
              `标记账号需要人工校验失败 ${account.username}：${(updateError as Error).message}`,
            );
          },
        );
        warn(`账号 ${account.username} 已标记 needVerify=true，后续发布将跳过`);
      }
      failures.push({
        account: account.username,
        page: null,
        error: (error as Error).message,
      });
      warn(`Facebook 账号处理失败 ${account.username}：${(error as Error).message}`);
      if (options.manualLogin && api) {
        const currentUrl = await api.url().catch(() => "");
        warn(`可在可见浏览器中人工处理后重跑。当前页面：${currentUrl}`);
      }
    }
    await jitter(options, 3);
  }

  if (!completed) {
    throw new AppError(
      "FACEBOOK_PUBLISH_INCOMPLETE",
      "至少一个主页发布失败，未把短剧写入 published.json。成功主页已写入 publish-state.json，可安全重跑。",
      failures,
    );
  }

  if (appendPublished) {
    for (const item of batch) {
      await appendPublishedTitle(item.selection.title);
    }
    log(
      `全部主页批量发布完成，已写入 published.json：${batch
        .map((item) => item.selection.title)
        .join(" / ")}`,
    );
  }
}

async function terminateStalePublishProcesses(): Promise<void> {
  let processIds: number[] = [];
  if (process.platform === "win32") {
    const powershell = path.join(
      process.env.SystemRoot || "C:\\Windows",
      "System32",
      "WindowsPowerShell",
      "v1.0",
      "powershell.exe",
    );
    const output = execFileSync(
      powershell,
      [
        "-NoProfile",
        "-NonInteractive",
        "-Command",
        "Get-CimInstance Win32_Process -Filter \"Name = 'node.exe'\" | " +
          "Where-Object { $_.CommandLine -match '(^|[\\\\/\\s\"''])index\\.ts([\"'']|\\s|$)' -and " +
          "$_.CommandLine -match '--yes' } | " +
          "Select-Object -ExpandProperty ProcessId | ConvertTo-Json -Compress",
      ],
      { encoding: "utf8", windowsHide: true, timeout: 5_000, stdio: ["ignore", "pipe", "ignore"] },
    ).trim();
    processIds = (output.match(/\d+/g) || []).map(Number);
  } else {
    const output = execFileSync("ps", ["-eo", "pid=,args="], {
      encoding: "utf8",
      timeout: 5_000,
    });
    processIds = output
      .split(/\r?\n/)
      .map((line) => line.trim().match(/^(\d+)\s+(.*)$/))
      .filter(
        (match): match is RegExpMatchArray =>
          !!match && /\bindex\.ts\b/.test(match[2]) && match[2].includes("--yes"),
      )
      .map((match) => Number(match[1]));
  }

  const candidates = [...new Set(processIds)].filter(
    (pid) => Number.isInteger(pid) && pid > 4 && pid !== process.pid,
  );
  if (candidates.length === 0) return;

  warn(`发现旧发布进程，准备关闭：${candidates.join(" / ")}`);
  if (process.platform === "win32") {
    for (const pid of candidates) {
      try {
        execFileSync("taskkill.exe", ["/PID", String(pid), "/T", "/F"], {
          stdio: "ignore",
          windowsHide: true,
          timeout: 10_000,
        });
        log(`已关闭旧发布进程树：PID ${pid}`);
      } catch {
        // A parent tree may already have terminated one of its child processes.
      }
    }
    await sleep(1_000);
    return;
  }

  for (const pid of candidates) {
    try {
      process.kill(pid, "SIGTERM");
    } catch {
      // Process exited before the signal was delivered.
    }
  }
  await sleep(1_000);
  for (const pid of candidates) {
    try {
      process.kill(pid, 0);
      process.kill(pid, "SIGKILL");
    } catch {
      // Already stopped.
    }
  }
}

async function forceCloseResidualProjectBrowsers(
  basePort: number,
  closeInstanceServices = true,
): Promise<void> {
  if (process.platform !== "win32") return;
  const profileRoot = path.join(RUNTIME_DIR, "profiles");
  const powershell = path.join(
    process.env.SystemRoot || "C:\\Windows",
    "System32",
    "WindowsPowerShell",
    "v1.0",
    "powershell.exe",
  );
  const escapedRoot = profileRoot.replace(/'/g, "''");
  const output = execFileSync(
    powershell,
    [
      "-NoProfile",
      "-NonInteractive",
      "-Command",
      "Get-CimInstance Win32_Process -Filter \"Name = 'chrome.exe'\" | " +
        `Where-Object { $_.CommandLine -like '*${escapedRoot}*' -and ` +
        "$_.CommandLine -notmatch '--type=' } | " +
        "Select-Object -ExpandProperty ProcessId | ConvertTo-Json -Compress",
    ],
        { encoding: "utf8", windowsHide: true, timeout: 5_000, stdio: ["ignore", "pipe", "ignore"] },
  ).trim();
  const processIds = [...new Set((output.match(/\d+/g) || []).map(Number))].filter(
    (pid) => Number.isInteger(pid) && pid > 4 && pid !== process.pid,
  );
  if (processIds.length > 0) {
    warn(`发现残留的项目 profile 浏览器，强制关闭：${processIds.join(" / ")}`);
    for (const pid of processIds) {
      try {
        execFileSync("taskkill.exe", ["/PID", String(pid), "/T", "/F"], {
          stdio: "ignore",
          windowsHide: true,
          timeout: 15_000,
        });
        log(`已关闭残留 profile 浏览器进程树：PID ${pid}`);
      } catch {
        // A parent tree may already have terminated one of its children.
      }
    }
  }

  if (!closeInstanceServices) {
    await sleep(500);
    return;
  }

  const portEnd = basePort + 100;
  const listenerOutput = execFileSync(
    powershell,
    [
      "-NoProfile",
      "-NonInteractive",
      "-Command",
      "Get-NetTCPConnection -State Listen | " +
        `Where-Object { $_.LocalPort -ge ${basePort} -and $_.LocalPort -le ${portEnd} } | ` +
        "Select-Object -ExpandProperty OwningProcess -Unique | ConvertTo-Json -Compress",
    ],
    { encoding: "utf8", windowsHide: true, timeout: 15_000 },
  ).trim();
  const listenerPids = [...new Set((listenerOutput.match(/\d+/g) || []).map(Number))];
  for (const pid of listenerPids) {
    try {
      const processInfo = execFileSync(
        powershell,
        [
          "-NoProfile",
          "-NonInteractive",
          "-Command",
          `$p = Get-Process -Id ${pid} -ErrorAction Stop; $p.ProcessName`,
        ],
        { encoding: "utf8", windowsHide: true, timeout: 5_000 },
      ).trim().toLocaleLowerCase();
      if (!processInfo.startsWith("pinchtab")) continue;
      execFileSync("taskkill.exe", ["/PID", String(pid), "/T", "/F"], {
        stdio: "ignore",
        windowsHide: true,
        timeout: 15_000,
      });
      log(`已关闭残留 PinchTab 实例服务：PID ${pid}`);
    } catch {
      // Listener may have exited while being inspected.
    }
  }
  await sleep(1_000);
}

async function closeRunningProjectProfiles(
  profileManager: ProfileManager,
  config: LoadedConfig,
): Promise<void> {
  const sourceBinding = (await fileExists(SOURCE_PROFILE_PATH))
    ? await readJson<SourceProfileBinding>(SOURCE_PROFILE_PATH).catch(() => undefined)
    : undefined;
  const profileIds = new Set(
    [
      ...config.accounts.facebook.map((account) => cleanText(account.profileId)),
      cleanText(sourceBinding?.profileId),
    ].filter(Boolean),
  );
  const profileNames = new Set(
    [
      ...config.accounts.facebook.map((account) =>
        `facebook-${account.username}`.replace(/[^a-zA-Z0-9_.-]/g, "-").slice(0, 60),
      ),
      cleanText(sourceBinding?.profileName) || "short-drama-sources",
    ].filter(Boolean),
  );
  const profiles = await profileManager.manager.request<ProfileSummary[]>("/profiles");
  const targets = profiles.filter(
    (profile) => profileIds.has(profile.id) || profileNames.has(profile.name || ""),
  );
  const instances = await profileManager.manager
    .request<Array<Record<string, unknown>>>("/instances", {
      timeoutMs: 10_000,
      retries: 0,
    })
    .catch(() => []);
  const activeTargets = targets.filter((profile) =>
    instances.some(
      (instance) =>
        cleanText(instance.profileId) === profile.id ||
        cleanText(instance.profileName) === profile.name,
    ),
  );
  if (activeTargets.length === 0) return;

  warn(
    `关闭上次残留的浏览器：${activeTargets
      .map((profile) => profile.name || profile.id)
      .join(" / ")}`,
  );
  for (const profile of activeTargets) {
    try {
      await profileManager.stopProfile(profile);
    } catch (error) {
      warn(
        `关闭旧 profile 失败 ${profile.name || profile.id}：${(error as Error).message}`,
      );
    }
  }
  debug("发布启动前的旧 profile 清理完成");
}

async function runFacebookAccountsSequentially(
  config: LoadedConfig,
  runtime: PinchTabRuntime,
  manager: PinchTabApi,
  profileManager: ProfileManager,
  accounts: FacebookAccount[],
  batch: FacebookPublishingBatchItem[],
  options: CliOptions,
): Promise<Array<{ username: string; success: boolean; error?: string }>> {
  const results: Array<{ username: string; success: boolean; error?: string }> = [];
  for (const [accountIndex, account] of accounts.entries()) {
    setLogContext(account.username);
    section(
      `账号 ${accountIndex + 1}/${accounts.length} 开始`,
    );
    let profile: ProfileSummary | undefined;
    try {
      const profileName =
        `facebook-${account.username}`.replace(/[^a-zA-Z0-9_.-]/g, "-").slice(0, 60);
      profile = await profileManager.ensureProfile(
        profileName,
        `Facebook automation for ${account.username}`,
        account.profileId,
      );
      if (account.profileId !== profile.id) {
        await saveFacebookProfileId(ACCOUNTS_PATH, account.username, profile.id);
        account.profileId = profile.id;
      }
      const singleAccounts: AccountsFile = {
        ...config.accounts,
        facebook: [account],
      };
      const prepared = await prepareFacebookPagesForPublishing(
        profileManager,
        singleAccounts,
        config.homepages,
        config.automation.facebookPagesPerAccount,
        options,
      );
      await runFacebookPublishing(
        runtime,
        manager,
        profileManager,
        singleAccounts,
        config.homepages,
        prepared,
        batch,
        options,
        account.username,
        false,
      );
      const date = currentShanghaiDate();
      await saveFacebookPublishedDate(ACCOUNTS_PATH, account.username, date);
      log(`账号发布成功（${date}）`);
      results.push({ username: account.username, success: true });
    } catch (error) {
      if (isFacebookHumanVerificationTimeout(error)) {
        await saveFacebookNeedVerify(ACCOUNTS_PATH, account.username, true).catch(
          (updateError) => {
            warn(
              `标记账号需要人工校验失败 ${account.username}：${(updateError as Error).message}`,
            );
          },
        );
        warn(`账号 ${account.username} 已标记 needVerify=true，后续发布将跳过`);
      }
      const message = (error as Error).message;
      warn(`Facebook 账号发布失败 ${account.username}：${message}`);
      results.push({ username: account.username, success: false, error: message });
    } finally {
      if (profile) {
        try {
          await profileManager.stopProfile(profile);
          debug(`账号 profile 和浏览器已关闭：${account.username}`);
        } catch (error) {
          const message = (error as Error).message;
          if (!/no active instance|404/i.test(message)) {
            warn(`关闭 Facebook profile 失败 ${account.username}：${message}`);
          }
        }
      }
    }
    await jitter(options, 3);
  }
  return results;
}

type LoadedConfig = Awaited<ReturnType<typeof validateConfig>>;

async function collectBusinessSuiteUploaderState(
  api: PinchTabApi,
): Promise<Record<string, unknown>> {
  return api.evaluate<Record<string, unknown>>(`(() => {
    const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const controls = [...document.querySelectorAll('button, a, [role="button"], [role="menuitem"]')]
      .filter(visible)
      .map((el) => ({
        tag: el.tagName,
        role: el.getAttribute('role') || '',
        text: clean(el.innerText || el.getAttribute('aria-label')),
        ariaLabel: clean(el.getAttribute('aria-label')),
        disabled: !!el.disabled || el.getAttribute('aria-disabled') === 'true',
      }))
      .filter((item) => item.text)
      .slice(0, 240);
    const fileInputs = [...document.querySelectorAll('input[type="file"]')].map((el) => ({
      accept: el.getAttribute('accept') || '',
      multiple: !!el.multiple,
      ariaLabel: clean(el.getAttribute('aria-label')),
      title: clean(el.getAttribute('title')),
      visible: visible(el),
    }));
    return {
      title: document.title,
      url: location.href,
      bodyText: clean(document.body?.innerText || '').slice(0, 12000),
      controls,
      fileInputs,
    };
  })()`);
}

async function probeBusinessSuiteUploaderForPage(
  pageApi: PinchTabApi,
  page: FacebookPage,
  options: CliOptions,
): Promise<Record<string, unknown>> {
  log(`探测子主页上传编辑器：${page.name}`);
  const report: Record<string, unknown> = {
    page: { id: page.id, name: page.name, url: page.url },
  };
  let suiteApi: PinchTabApi | undefined;
  try {
    await openFacebookProfileMenu(pageApi);
    await selectFacebookProfileInSwitcher(pageApi, page.name);
    await pageApi.waitForNetworkIdle(20_000).catch(() => undefined);
    await verifyFacebookActiveProfile(pageApi, page.name);
    await pageApi.navigate(page.url);
    await pageApi.waitForExpression(
      `document.readyState === 'complete' && !!document.querySelector('[role="main"]')`,
      FACEBOOK_AUTH_TIMEOUT_MS,
      `Facebook 子主页 ${page.name}`,
    );
    await useFacebookPageIfPrompted(pageApi, page.name);
    const businessUrl = await getMetaBusinessSuiteUrlForPage(pageApi, page);
    suiteApi = await pageApi.openTab(businessUrl);
    await suiteApi.waitForExpression(
      `document.readyState === 'complete' && /Meta Business Suite/i.test(document.title)`,
      120_000,
      `Meta Business Suite 首页（${page.name}）`,
    );
    report.businessSuite = await collectBusinessSuiteUploaderState(suiteApi);

    const moreSelector = await suiteApi.evaluate<string | null>(`(() => {
      ${cssPathFunction()}
      const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      };
      const more = [...document.querySelectorAll('button, [role="button"]')].find(
        (el) => visible(el) && /^More$/i.test(clean(el.innerText || el.getAttribute('aria-label'))),
      );
      return more ? cssPath(more) : null;
    })()`);
    report.moreButtonFound = !!moreSelector;
    if (!moreSelector) return report;

    await suiteApi.action({ kind: "click", selector: moreSelector, mode: "dom" });
    await sleep(1_500);
    report.moreMenu = await collectBusinessSuiteUploaderState(suiteApi);

    const bulkSelector = await suiteApi.evaluate<string | null>(`(() => {
      ${cssPathFunction()}
      const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
      const item = [...document.querySelectorAll(
        '[role="menuitem"], button, [role="button"], a'
      )].find((el) =>
        /^Bulk upload reels?$/i.test(clean(el.innerText || el.getAttribute('aria-label')))
      );
      return item ? cssPath(item) : null;
    })()`);
    report.bulkUploadMenuItemFound = !!bulkSelector;
    if (!bulkSelector) return report;

    await suiteApi.action({ kind: "click", selector: bulkSelector, mode: "dom" }).catch((error) => {
      const message = (error as Error).message || "";
      if (
        !/unexpected page navigation|navigation_changed/i.test(message) &&
        (!(error instanceof PinchTabHttpError) || error.status !== 409)
      ) {
        throw error;
      }
    });
    await suiteApi.waitForNetworkIdle(20_000).catch(() => undefined);
    await jitter(options, 1);
    await sleep(3_000);
    report.composer = await collectBusinessSuiteUploaderState(suiteApi);
    return report;
  } catch (error) {
    report.error = (error as Error).message;
    return report;
  } finally {
    await suiteApi?.close();
  }
}

async function probeFacebookUploaderPages(
  profileManager: ProfileManager,
  config: LoadedConfig,
  options: CliOptions,
): Promise<void> {
  const account = config.accounts.facebook.find(
    (item) => item.username === options.facebookProbeAccount,
  );
  if (!account) {
    throw new AppError(
      "FACEBOOK_PROBE_ACCOUNT_NOT_FOUND",
      `accounts.json 中找不到 Facebook 账号 ${options.facebookProbeAccount}`,
    );
  }
  setLogContext(account.username);
  const profileName =
    `facebook-${account.username}`.replace(/[^a-zA-Z0-9_.-]/g, "-").slice(0, 60);
  const profile = await profileManager.ensureProfile(
    profileName,
    `Facebook automation for ${account.username}`,
    account.profileId,
  );
  const api = await profileManager.startProfile(profile);
  await ensureFacebookLogin(api, account, options);
  await saveFacebookProfileId(ACCOUNTS_PATH, account.username, profile.id);
  const discoveredPages = await discoverFacebookPages(api, options);
  const pages = await ensureFiveDramaFacebookPages(
    api,
    discoveredPages,
    config.homepages,
    config.automation.facebookPagesPerAccount,
    options,
  );
  const currentTab = await api.request<{ tabId?: string }>("/url", {
    timeoutMs: 5_000,
    retries: 0,
  }).catch(() => undefined);
  const pageApi = currentTab?.tabId ? api.withTab(currentTab.tabId) : api;
  const results: Array<Record<string, unknown>> = [];
  for (const page of pages) {
    results.push(await probeBusinessSuiteUploaderForPage(pageApi, page, options));
  }
  const reportPath = path.join(LOG_DIR, "facebook-uploader-probe.json");
  await writeJsonAtomic(reportPath, {
    account: account.username,
    profileId: profile.id,
    generatedAt: new Date().toISOString(),
    results,
  });
  log(`上传编辑器探测完成：${reportPath}`);
}

async function checkFacebookAccounts(
  profileManager: ProfileManager,
  config: LoadedConfig,
  options: CliOptions,
): Promise<void> {
  const accountsToCheck = options.facebookCheckAccount
    ? config.accounts.facebook.filter(
        (account) => account.username === options.facebookCheckAccount,
      )
    : config.accounts.facebook;
  if (accountsToCheck.length === 0) {
    throw new AppError(
      "FACEBOOK_CHECK_ACCOUNT_NOT_FOUND",
      `accounts.json 中找不到 Facebook 账号 ${options.facebookCheckAccount}`,
    );
  }

  for (const account of accountsToCheck) {
    setLogContext(account.username);
    const profileName =
      `facebook-${account.username}`.replace(/[^a-zA-Z0-9_.-]/g, "-").slice(0, 60);
    const profile = await profileManager.ensureProfile(
      profileName,
      `Facebook automation for ${account.username}`,
      account.profileId,
    );
    if (account.profileId !== profile.id) {
      await saveFacebookProfileId(ACCOUNTS_PATH, account.username, profile.id);
    }
    const api = await profileManager.startProfile(profile);
    await ensureFacebookLogin(api, account, options);
    await saveFacebookProfileId(ACCOUNTS_PATH, account.username, profile.id);
    log(`Facebook 账号 ${account.username} 已绑定 profile ${profile.id}`);
    const discoveredPages = await discoverFacebookPages(api, options);
    const pages = await ensureFiveDramaFacebookPages(
      api,
      discoveredPages,
      config.homepages,
      config.automation.facebookPagesPerAccount,
      options,
    );
    log(`Facebook 检查完成：profile=${profile.id}，已发现主页 ${pages.length} 个`);
    for (const page of pages) log(`主页：${page.name} | ${page.url}`);
  }
}

async function runStandalonePinchTab(options: CliOptions): Promise<void> {
  section("启动 PinchTab");
  const runtime = new PinchTabRuntime(options);
  const manager = await runtime.start();
  const health = await manager.health();
  log(
    `PinchTab 已就绪：http://127.0.0.1:${options.port}（${String(
      health.status || "unknown",
    )}）`,
  );
  log("保持此进程运行；发布时另开终端执行 npm run publish");

  await new Promise<void>((resolve) => {
    let finished = false;
    const finish = (): void => {
      if (finished) return;
      finished = true;
      process.off("SIGINT", shutdown);
      process.off("SIGTERM", shutdown);
      resolve();
    };
    const shutdown = (): void => {
      void runtime.stop().finally(finish);
    };
    process.once("SIGINT", shutdown);
    process.once("SIGTERM", shutdown);
    runtime.process?.once("exit", () => {
      warn("PinchTab 管理服务已退出");
      finish();
    });
  });
}

async function main(): Promise<void> {
  const options = parseArgs(process.argv.slice(2));
  if (options.help) {
    printHelp();
    return;
  }

  const config = await validateConfig(!options.prepareOnly);
  if (options.checkConfig) {
    log("配置检查通过");
    log(`Windows 账号：${config.accounts.facebook.length} 个`);
    log(`可用主页配置：${config.homepages.length} 个`);
    log(`已发布短剧：${config.published.length} 条`);
    log(
      `运行配置：短剧 ${config.automation.dramaSelectionCount} 部，每部视频 ${config.automation.videosPerDrama} 个，每账号主页 ${config.automation.facebookPagesPerAccount} 个，账号严格串行处理`,
    );
    const binary = await resolvePinchTabBinary();
    const chrome = discoverChromeBinary();
    log(`PinchTab：${binary}`);
    log(`Chrome：${chrome}`);
    return;
  }

  if (options.startPinchTab) {
    await runStandalonePinchTab(options);
    return;
  }

  if (options.confirmPublish) {
    try {
      await terminateStalePublishProcesses();
    } catch (error) {
      warn(
        `旧发布进程扫描失败，跳过该步骤并继续启动：${(error as Error).message}`,
      );
    }
    try {
      await forceCloseResidualProjectBrowsers(
        options.port,
        !options.externalPinchTab,
      );
    } catch (error) {
      warn(
        `残留浏览器扫描失败，继续交给 PinchTab cleanup 处理：${(error as Error).message}`,
      );
    }
  }

  section("准备发布环境");
  const runtime = new PinchTabRuntime(options);
  let manager: PinchTabApi | undefined;
  let profileManager: ProfileManager | undefined;
  let serviceApi: PinchTabApi | undefined;
  let sourceProfile: ProfileSummary | undefined;
  let sourceProfileStopped = false;
  const stopSourceProfile = async (): Promise<void> => {
    if (!profileManager || !sourceProfile || sourceProfileStopped) return;
    sourceProfileStopped = true;
    await profileManager.stopProfile(sourceProfile);
    serviceApi = undefined;
    debug(`王牌智媒 / BigSpy profile 已停止：${sourceProfile.name || sourceProfile.id}`);
  };

  try {
    manager = await runtime.start();
    profileManager = new ProfileManager(manager, runtime.token, options);
    if (options.confirmPublish) {
      await closeRunningProjectProfiles(profileManager, config);
    }
    if (options.facebookProbeAccount) {
      await probeFacebookUploaderPages(profileManager, config, options);
      return;
    }
    if (options.facebookCheck) {
      await checkFacebookAccounts(profileManager, config, options);
      return;
    }
    const testTitle = cleanText(process.env.PINCHTAB_TEST_BIGSPY_TITLE || "");
    const testTitles = cleanText(process.env.PINCHTAB_TEST_BIGSPY_TITLES || "")
      .split("|")
      .map(cleanText)
      .filter(Boolean);
    const sourceCache = await loadSourceResourceCache();
    const cachedResources = testTitle || testTitles.length
      ? []
      : await reusableSourceResources(
          sourceCache,
          config.published,
          config.automation.dramaSelectionCount,
          config.automation.videosPerDrama,
        );
    let selections = cachedResources.map((resource) => resource.selection);
    const creativeByTitle = new Map<string, DownloadedCreative[]>();
    for (const resource of cachedResources) {
      creativeByTitle.set(normalizedTitle(resource.selection.title), resource.creatives);
      debug(
        `复用资源缓存：${resource.selection.title}（已下载 ${resource.creatives.length}/${config.automation.videosPerDrama} 个视频）`,
      );
    }
    if (cachedResources.length > 0) {
      log(`资源缓存：复用 ${cachedResources.length} 部短剧`);
    }

    let needsSourceBrowser =
      selections.length < config.automation.dramaSelectionCount;
    if (!needsSourceBrowser) {
      needsSourceBrowser = selections.some(
        (selection) =>
          (creativeByTitle.get(normalizedTitle(selection.title))?.length || 0) <
          config.automation.videosPerDrama,
      );
    }
    if (testTitle || testTitles.length) needsSourceBrowser = true;

    if (needsSourceBrowser) {
      const storedSourceProfile = (await fileExists(SOURCE_PROFILE_PATH))
        ? await readJson<SourceProfileBinding>(SOURCE_PROFILE_PATH)
        : undefined;
      const serviceProfileName =
        cleanText(storedSourceProfile?.profileName) || "short-drama-sources";
      const serviceProfile = await profileManager.ensureProfile(
        serviceProfileName,
        "Shared profile for 王牌智媒 and BigSpy",
        cleanText(storedSourceProfile?.profileId) || undefined,
      );
      sourceProfile = serviceProfile;
      sourceProfileStopped = false;
      await writeJsonAtomic(SOURCE_PROFILE_PATH, {
        profileId: serviceProfile.id,
        profileName: serviceProfile.name || serviceProfileName,
        updatedAt: new Date().toISOString(),
      } satisfies SourceProfileBinding);
      debug(`王牌智媒 / BigSpy 共用 PinchTab profile：${serviceProfile.id}`);
      serviceApi = await profileManager.startProfile(serviceProfile);
    }

    if (testTitle || testTitles.length) {
      warn("已设置 BigSpy 测试标题：跳过王牌智媒，仅测试 BigSpy");
      selections = [...(testTitle ? [testTitle] : []), ...testTitles].map((title) => ({
          title,
          promotionText: "Test promotion copy",
        promotionLink: "",
          detailUrl: "",
        }));
      creativeByTitle.clear();
    } else if (selections.length < config.automation.dramaSelectionCount) {
      if (!serviceApi) {
        throw new AppError("SOURCE_BROWSER_NOT_READY", "王牌智媒浏览器未就绪");
      }
      const wangTab = await serviceApi.openTab(WANG_HOME_URL);
      try {
        try {
          const additional = await selectUnpublishedDramas(
            wangTab,
            config.published,
            options,
            config.automation.dramaSelectionCount - selections.length,
            selections.map((selection) => selection.title),
          );
          selections = [...selections, ...additional].slice(
            0,
            config.automation.dramaSelectionCount,
          );
        } catch (error) {
          if (
            selections.length > 0 &&
            error instanceof AppError &&
            ["ALL_DRAMAS_PUBLISHED", "DRAMA_PAGE_LIMIT"].includes(error.code)
          ) {
            warn(`王牌智媒没有补足目标数量，继续使用缓存资源：${error.message}`);
          } else {
            throw error;
          }
        }
      } finally {
        await wangTab.close();
      }
    }

    if (!(testTitle || testTitles.length) && selections.length > 0) {
      await saveSourceResourceCache(
        sourceCache,
        selections.map((selection) => ({
          selection,
          creatives: creativeByTitle.get(normalizedTitle(selection.title)) || [],
        })),
      );
      debug("王牌智媒短剧文案已写入资源缓存");
    }

    const cachedByTitle = new Map(
      cachedResources.map((resource) => [
        normalizedTitle(resource.selection.title),
        resource,
      ]),
    );
    const pendingSelections: DramaSelection[] = [];
    for (const selection of selections) {
      const available = await existingCreativesForSelection(
        selection,
        config.automation.videosPerDrama,
        cachedByTitle.get(normalizedTitle(selection.title))?.creatives || [],
      );
      if (available.length === config.automation.videosPerDrama) {
        debug(
          `复用短剧《${selection.title}》的 ${available.length} 个已下载视频`,
        );
        creativeByTitle.set(normalizedTitle(selection.title), available);
        continue;
      }
      pendingSelections.push(selection);
    }

    if (pendingSelections.length > 0) {
      if (!serviceApi) {
        throw new AppError("SOURCE_BROWSER_NOT_READY", "BigSpy 浏览器未就绪");
      }
      log(`下载视频：${pendingSelections.length} 部短剧`);
      const bigSpyTab = await serviceApi.openTab(BIGSPY_AD_LIBRARY_URL);
      try {
        await ensureBigSpyLogin(bigSpyTab, config.accounts.bigspy, options);
        for (const [index, selection] of pendingSelections.entries()) {
          log(
            `下载 ${index + 1}/${pendingSelections.length}：${selection.title}`,
          );
          try {
            const downloaded = await downloadPopularityCreatives(
              bigSpyTab,
              selection,
              options,
              config.automation.videosPerDrama,
            );
            creativeByTitle.set(normalizedTitle(selection.title), downloaded);
            if (!(testTitle || testTitles.length)) {
              await saveSourceResourceCache(
                sourceCache,
                selections.map((item) => ({
                  selection: item,
                  creatives:
                    creativeByTitle.get(normalizedTitle(item.title)) || [],
                })),
              );
            }
          } catch (error) {
            const message = (error as Error).message;
            if (
              /BIGSPY_(NO_RESULTS|INSUFFICIENT_CREATIVES|DAILY_SEARCH_LIMIT)|未找到短剧|搜索结果未包含目标短剧/i.test(
                message,
              )
            ) {
              warn(`BigSpy 没有可用视频，跳过短剧“${selection.title}”：${message}`);
              creativeByTitle.set(normalizedTitle(selection.title), []);
              if (!(testTitle || testTitles.length)) {
                await saveSourceResourceCache(
                  sourceCache,
                  selections.map((item) => ({
                    selection: item,
                    creatives:
                      creativeByTitle.get(normalizedTitle(item.title)) || [],
                  })),
                );
              }
              continue;
            }
            throw error;
          }
        }
      } finally {
        await bigSpyTab.close();
      }
    }

    if (!(testTitle || testTitles.length) && selections.length > 0) {
      await saveSourceResourceCache(
        sourceCache,
        selections.map((selection) => ({
          selection,
          creatives: creativeByTitle.get(normalizedTitle(selection.title)) || [],
        })),
      );
      debug(`王牌智媒 / BigSpy 资源缓存已更新：${SOURCE_RESOURCE_CACHE_PATH}`);
    }

    await stopSourceProfile();

    const batch: FacebookPublishingBatchItem[] = [];
    for (const selection of selections) {
      const downloaded = creativeByTitle.get(normalizedTitle(selection.title));
      if (!downloaded || downloaded.length !== config.automation.videosPerDrama) {
        warn(
          `短剧“${selection.title}”只有 ${downloaded?.length || 0}/${config.automation.videosPerDrama} 个视频，跳过该短剧并继续`,
        );
        continue;
      }
      for (const creative of downloaded) {
        batch.push({ selection, creative });
      }
    }

    if (batch.length === 0) {
      log("本次采集到的短剧均没有可用视频，正常结束，不执行 Facebook 发布");
      return;
    }

    log(
      `资源准备完成：${batch.length} 个视频`,
    );
    for (const [index, item] of batch.entries()) {
      log(
        `队列 ${index + 1}：${item.selection.title} | 人气 ${item.creative.popularity} | ${path.basename(item.creative.filePath)}`,
      );
    }

    const needsFacebookPlan =
      config.accounts.facebook.some((account) => !account.profileId) ||
      config.homepages.length < config.automation.facebookPagesPerAccount;
    if (needsFacebookPlan && !options.prepareOnly) {
      // Config was already validated; this branch documents the safety gate.
      debug("Facebook 主页配置可用");
    }

    if (options.prepareOnly) {
      log("已指定 --prepare-only，不执行 Facebook 登录、主页创建或发布");
      return;
    }

    const batchFile = path.join(RUNTIME_DIR, "publish-batch.json");
    await writeJsonAtomic(batchFile, {
      generatedAt: new Date().toISOString(),
      items: batch,
    } satisfies FacebookPublishingBatchFile);

    const skippedVerificationAccounts = config.accounts.facebook.filter(
      (account) => account.needVerify,
    );
    if (skippedVerificationAccounts.length > 0) {
      warn(
        `跳过 needVerify=true 的 Facebook 账号：${skippedVerificationAccounts
          .map((account) => account.username)
          .join(" / ")}`,
      );
    }
    const publishableAccounts = config.accounts.facebook.filter(
      (account) => !account.needVerify,
    );
    if (publishableAccounts.length === 0) {
      warn("没有 needVerify=false 的 Facebook 账号，本次不执行发布");
      return;
    }

    const accountResults = await runFacebookAccountsSequentially(
      config,
      runtime,
      manager,
      profileManager,
      publishableAccounts,
      batch,
      options,
    );
    const failedAccounts = accountResults.filter((item) => !item.success);
    if (failedAccounts.length > 0) {
      throw new AppError(
        "FACEBOOK_ACCOUNTS_INCOMPLETE",
        "至少一个 Facebook 账号发布失败，未写入 published.json",
        failedAccounts,
      );
    }
    for (const item of batch) {
      await appendPublishedTitle(item.selection.title);
    }
    section(`发布完成：${accountResults.length} 个账号，${batch.length} 个视频`);
  } finally {
    await stopSourceProfile();
    await runtime.stop();
  }
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main().catch((error: unknown) => {
    const appError =
      error instanceof AppError
        ? error
        : new AppError("UNEXPECTED", error instanceof Error ? error.message : String(error));
    console.error(`\n${logPrefix()}[${appError.code}] ${appError.message}`);
    if (appError.details !== undefined) {
      console.error(
        `${logPrefix()}${
          typeof appError.details === "string"
            ? appError.details
            : JSON.stringify(appError.details, null, 2)
        }`,
      );
    }
    process.exitCode = 1;
  });
}
