#!/usr/bin/env node
/**
 * Short-drama discovery, creative download, and Facebook Page publishing.
 *
 * This script intentionally uses PinchTab's local HTTP API. Credentials are sent
 * in request bodies, not command-line arguments, so they do not appear in the
 * process list or shell history.
 */

import { spawn, execFileSync, type ChildProcess } from "node:child_process";
import { createReadStream, createWriteStream } from "node:fs";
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
const WANG_CARD_POSTERS_EXPRESSION = `[
  ...document.querySelectorAll('main img[data-nimg="fill"][alt]')
].filter((image) => {
  const rect = image.getBoundingClientRect();
  return rect.height > 100 &&
    image.alt !== '轮播 Banner' &&
    image.alt !== '教程 Banner';
})`;
const WANG_CARD_HEADERS_EXPRESSION = `${WANG_CARD_POSTERS_EXPRESSION}
  .map((poster) => poster.parentElement?.parentElement?.parentElement)
  .map((card) => String(card?.children[0]?.innerText || '').replace(/\\s+/g, ' ').trim())
  .filter(Boolean)`;
const WANG_LANGUAGES = [
  "英语",
  "法语",
  "德语",
  "西班牙语",
  "韩语",
  "繁体中文",
  "日语",
  "印尼语",
  "阿拉伯语",
  "泰语",
  "葡语",
  "土耳其语",
  "简体中文",
  "意大利语",
  "波兰语",
  "马来语",
  "俄语",
  "印地语",
];
const FACEBOOK_HOME_URL = "https://www.facebook.com/";
const FACEBOOK_AUTH_TIMEOUT_MS = 120_000;
const FACEBOOK_HUMAN_VERIFICATION_POLL_MS = 3_000;
const FACEBOOK_HUMAN_VERIFICATION_TIMEOUT_SECONDS = 60;
const FACEBOOK_HUMAN_VERIFICATION_TIMEOUT_MS =
  FACEBOOK_HUMAN_VERIFICATION_TIMEOUT_SECONDS * 1_000;
const FACEBOOK_HUMAN_VERIFICATION_LOG_INTERVAL_MS = 30_000;
const PROFILE_START_TIMEOUT_MS = 90_000;
const PERSISTED_INSTANCE_PROBE_TIMEOUT_MS = 12_000;
const BIGSPY_DETAIL_TIMEOUT_MS = 180_000;
const BIGSPY_RESULT_TIMEOUT_MS = 120_000;
const BIGSPY_SEARCH_OUTCOME_TIMEOUT_MS = 30_000;
const VIDEO_DOWNLOAD_CHUNK_SIZE = 16 * 1024 * 1024;
const VIDEO_DOWNLOAD_CONCURRENCY = 6;
const VIDEO_DOWNLOAD_CHUNK_RETRIES = 4;
const FACEBOOK_PAGES_URL =
  "https://www.facebook.com/pages/?category=your_pages&ref=bookmarks";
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
  reelsComposerUrls?: Record<string, string>;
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
const recentLogMessages = new Map<string, number>();
const LOG_DEDUP_WINDOW_MS = 5_000;
let failureDiagnosticReported = false;

function setLogContext(value: string | undefined): void {
  logContext = cleanText(value || "");
}

function shouldEmitLog(level: "LOG" | "WARN" | "DEBUG", message: string): boolean {
  const now = Date.now();
  const key = `${level}|${logContext}|${cleanText(message).replace(/\s+/g, " ")}`;
  const previous = recentLogMessages.get(key);
  if (previous !== undefined && now - previous < LOG_DEDUP_WINDOW_MS) {
    return false;
  }
  recentLogMessages.set(key, now);
  if (recentLogMessages.size > 200) {
    for (const [item, timestamp] of recentLogMessages) {
      if (now - timestamp >= LOG_DEDUP_WINDOW_MS) recentLogMessages.delete(item);
    }
  }
  return true;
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
  if (!shouldEmitLog("LOG", message)) return;
  console.log(`${logPrefix()}${message}`);
}

function warn(message: string): void {
  if (!shouldEmitLog("WARN", message)) return;
  console.warn(`${logPrefix()}WARN ${message}`);
}

function section(message: string): void {
  recentLogMessages.clear();
  console.log(`\n${logPrefix()}== ${message} ==`);
}

function debug(message: string): void {
  if (process.env.PINCHTAB_DEBUG !== "1") return;
  if (!shouldEmitLog("DEBUG", message)) return;
  console.log(`${logPrefix()}DEBUG ${message}`);
}

function reportFailureDiagnostic(error: unknown): void {
  if (failureDiagnosticReported) return;
  failureDiagnosticReported = true;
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
}

function isTransientPageContextError(error: unknown): boolean {
  const message = error instanceof Error ? error.message : String(error || "");
  return /context canceled|execution context was destroyed|cannot find context|navigating frame was detached|target closed while evaluating|tab manager not initialized|no current tab for agent|no_current_tab/i.test(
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
  private lastKnownUrl: string;
  private readonly cdpTargetCache = new Map<string, Record<string, unknown>>();

  constructor(
    baseUrl: string,
    token: string,
    agentId: string,
    tabId?: string,
    lastKnownUrl = "",
  ) {
    this.baseUrl = baseUrl.replace(/\/$/, "");
    this.token = token;
    this.agentId = agentId;
    this.tabId = tabId;
    this.lastKnownUrl = lastKnownUrl;
  }

  withTab(tabId?: string): PinchTabApi {
    return new PinchTabApi(
      this.baseUrl,
      this.token,
      this.agentId,
      tabId || this.tabId,
      this.lastKnownUrl,
    );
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

  private async resolveBlockingBrowserDialog(
    action: "accept" | "dismiss",
  ): Promise<boolean> {
    if (!this.tabId) return false;
    const state = await this.request<{
      dialogPresent?: boolean;
      dialogType?: string;
    }>(`/tabs/${encodeURIComponent(this.tabId)}/state`, {
      timeoutMs: 5000,
      retries: 0,
    }).catch(() => undefined);
    if (!state?.dialogPresent) return false;
    log(
      action === "accept"
        ? "检测到浏览器离开提示，确认页面跳转"
        : "检测到浏览器离开提示，取消刷新并保留当前页面",
    );
    await this.request("/dialog", {
      body: { action },
      timeoutMs: 5000,
      retries: 0,
    });
    return true;
  }

  async navigate(url: string, timeoutSeconds = 90): Promise<void> {
    this.lastKnownUrl = url;
    await this.resolveBlockingBrowserDialog("dismiss");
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
    const navigate = () =>
      this.request<Record<string, unknown>>("/navigate", {
        body: { url, timeout: timeoutSeconds },
        timeoutMs: (timeoutSeconds + 10) * 1000,
      });
    let result: Record<string, unknown>;
    try {
      result = await navigate();
    } catch (error) {
      const dialogBlocked =
        error instanceof PinchTabHttpError &&
        error.status === 409 &&
        /dialog|beforeunload|blocked by a JavaScript dialog/i.test(error.message);
      if (!dialogBlocked || !(await this.resolveBlockingBrowserDialog("accept"))) {
        throw error;
      }
      result = await navigate();
    }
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
    const tab = new PinchTabApi(
      this.baseUrl,
      this.token,
      this.agentId,
      tabId,
      url,
    );
    await tab.waitForExpression(
      "document.readyState === 'interactive' || document.readyState === 'complete'",
      30000,
      "新标签页加载",
    );
    return tab;
  }

  async close(): Promise<void> {
    if (!this.tabId) return;
    this.cdpTargetCache.delete(`${this.baseUrl}|${this.tabId}`);
    await this.request("/close", {
      body: { tabId: this.tabId },
      retries: 0,
    }).catch(() => undefined);
  }

  private async recoverEvaluationTab(): Promise<boolean> {
    const startedAt = Date.now();
    const deadline = startedAt + 30_000;
    let createdFallbackTab = false;
    while (Date.now() < deadline) {
      try {
        const current = await this.request<{ tabId?: string; url?: string }>("/url", {
          timeoutMs: 5_000,
          retries: 0,
        });
        if (current.tabId) {
          this.tabId = current.tabId;
          if (
            this.lastKnownUrl &&
            this.lastKnownUrl !== "about:blank" &&
            current.url === "about:blank"
          ) {
            await this.request("/navigate", {
              body: { url: this.lastKnownUrl, timeout: 60 },
              timeoutMs: 70_000,
              retries: 0,
            }).catch(() => undefined);
          }
          debug(`PinchTab tab manager 已恢复：${this.tabId}`);
          return true;
        }
      } catch {
        // The instance may still be initializing its tab manager.
      }

      try {
        const tabs = await this.request<Array<Record<string, unknown>>>("/tabs", {
          timeoutMs: 5_000,
          retries: 0,
        });
        const page = tabs.find(
          (tab) => tab.type === "page" && typeof tab.id === "string",
        );
        if (page?.id) {
          this.tabId = String(page.id);
          debug(`PinchTab tab manager 已恢复：${this.tabId}`);
          return true;
        }
      } catch {
        // Continue waiting for the instance tab manager.
      }

      if (!createdFallbackTab && Date.now() - startedAt >= 8_000) {
        createdFallbackTab = true;
        try {
          const result = await this.request<Record<string, unknown>>("/tab", {
            body: {
              action: "new",
              url: this.lastKnownUrl || "about:blank",
            },
            timeoutMs: 60_000,
            retries: 0,
          });
          const tabId = result.tabId || result.id;
          if (typeof tabId === "string") {
            this.tabId = tabId;
            debug(`PinchTab tab manager 已恢复：${this.tabId}`);
            return true;
          }
        } catch {
          // Wait for the instance to finish initializing.
        }
      }
      await sleep(1_000);
    }
    return false;
  }

  async ensureTabManagerInitialized(): Promise<boolean> {
    return this.recoverEvaluationTab();
  }

  async evaluate<T>(expression: string, awaitPromise = true): Promise<T> {
    let lastError: unknown;
    for (let attempt = 0; attempt < 8; attempt++) {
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
        const transient = isTransientPageContextError(error);
        if (!transient || attempt >= 7) throw error;
        if (transient) await this.recoverEvaluationTab();
        await sleep(Math.min(3_000, 500 * (attempt + 1)));
      }
    }
    throw lastError instanceof Error
      ? lastError
      : new AppError("PINCHTAB_EVALUATE", String(lastError));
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
      const remainingMs = Math.max(1, deadline - Date.now());
      const watchMs = Math.min(2_000, remainingMs);
      try {
        const ok = await this.evaluate<boolean>(
          `new Promise((resolve) => {
            let settled = false;
            let observer;
            let interval;
            let timeout;
            const finish = (matched) => {
              if (settled) return;
              settled = true;
              observer?.disconnect();
              clearInterval(interval);
              clearTimeout(timeout);
              resolve(matched);
            };
            const check = () => {
              if (settled) return;
              try {
                if (${expression}) finish(true);
              } catch {
                // The current DOM or execution context may be changing.
              }
            };
            observer = new MutationObserver(check);
            observer.observe(document.documentElement || document, {
              childList: true,
              subtree: true,
              attributes: true,
              characterData: true,
            });
            interval = setInterval(check, 120);
            timeout = setTimeout(() => finish(false), ${watchMs});
            check();
          })`,
        );
        if (ok) return;
      } catch {
        // Navigation or a transient evaluate failure; retry.
      }
      const retryDelayMs = Math.min(120, Math.max(0, deadline - Date.now()));
      if (retryDelayMs > 0) await sleep(retryDelayMs);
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
    const ready = await this.waitForExpression(
      `(() => {
        const el = document.querySelector(${JSON.stringify(selector)});
        if (!el) return false;
        const style = getComputedStyle(el);
        return style.display !== 'none' && style.visibility !== 'hidden' &&
          Number(style.opacity || 1) > 0.05 &&
          !el.disabled && el.getAttribute('aria-disabled') !== 'true';
      })()`,
      Math.max(5_000, stableForMs + 3_000),
      `点击目标可交互：${selector}`,
    ).then(() => true).catch(() => false);
    if (!ready) {
      throw new AppError("CLICK_TARGET_NOT_READY", `点击目标不可交互：${selector}`);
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
    const clicked = await this.evaluate<boolean>(`(() => {
      const el = document.querySelector(${JSON.stringify(selector)});
      if (!el) return false;
      el.scrollIntoView({ block: 'center', inline: 'center', behavior: 'instant' });
      if (typeof el.focus === 'function') el.focus({ preventScroll: true });
      if (typeof el.click === 'function') {
        el.click();
        return true;
      }
      el.dispatchEvent(new MouseEvent('click', {
        bubbles: true,
        cancelable: true,
        composed: true,
        view: window,
      }));
      return true;
    })()`);
    if (!clicked) {
      throw new AppError("CLICK_TARGET_NOT_FOUND", `无法通过 DOM 点击控件：${selector}`);
    }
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
      const options = {
        bubbles: true,
        cancelable: true,
        composed: true,
        view: window,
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
      const style = getComputedStyle(el);
      const parents = [];
      let cursor = el.parentElement;
      for (let i = 0; i < 5 && cursor; i++, cursor = cursor.parentElement) {
        const parentStyle = getComputedStyle(cursor);
        parents.push({
          tag: cursor.tagName,
          cls: String(cursor.className || '').slice(0, 160),
          role: cursor.getAttribute('role'),
          ariaLabel: cursor.getAttribute('aria-label'),
          pointerEvents: parentStyle.pointerEvents,
          display: parentStyle.display,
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
    const cacheKey = this.tabId ? `${this.baseUrl}|${this.tabId}` : undefined;
    const cached = cacheKey ? this.cdpTargetCache.get(cacheKey) : undefined;
    if (cached?.webSocketDebuggerUrl) return cached;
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
        if (cacheKey) this.cdpTargetCache.set(cacheKey, target);
        debug(`使用 Chrome CDP 端口：${port}`);
        return target;
      }
    }
    for (let start = 0; start < remainingPorts.length; start += 16) {
      const ports = remainingPorts.slice(start, start + 16);
      const results = await Promise.all(ports.map(readTargets));
      const target = findInTargets(results.flat());
      if (target?.webSocketDebuggerUrl) {
        if (cacheKey) this.cdpTargetCache.set(cacheKey, target);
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
      const markResult = await send("Runtime.evaluate", {
        expression: `(() => {
          const button = document.querySelector(${JSON.stringify(buttonSelector)});
          if (!button) return false;
          button.scrollIntoView({ block: 'center', inline: 'center', behavior: 'instant' });
          button.setAttribute('data-codex-native-upload-button', '1');
          return true;
        })()`,
        returnByValue: true,
      });
      const marked = (markResult.result as { value?: boolean } | undefined)?.value;
      if (!marked) {
        throw new AppError("CDP_NATIVE_CHOOSER_BUTTON_NOT_FOUND", "找不到 Add Video 按钮");
      }
      const nativeButtonSelector = '[data-codex-native-upload-button="1"]';
      const clickRequest = this
        .action({ kind: "click", selector: nativeButtonSelector })
        .then(() => ({ ok: true as const }))
        .catch((error: unknown) => ({ ok: false as const, error }));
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
            const button = document.querySelector(${JSON.stringify(nativeButtonSelector)});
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
      await Promise.race([clickRequest, sleep(1_000)]);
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

  private async probeVideoRangeSupport(url: string): Promise<number | null> {
    try {
      const response = await fetch(url, {
        headers: {
          Accept: "video/mp4,video/*;q=0.9,*/*;q=0.5",
          "User-Agent":
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/158.0.0.0 Safari/537.36",
          Range: "bytes=0-0",
        },
        signal: AbortSignal.timeout(20_000),
      });
      const contentRange = response.headers.get("content-range") || "";
      await response.body?.cancel().catch(() => undefined);
      if (response.status !== 206) return null;
      const match = contentRange.match(/bytes\s+0-0\/(\d+)/i);
      const totalSize = Number(match?.[1] || 0);
      return Number.isSafeInteger(totalSize) && totalSize > 0 ? totalSize : null;
    } catch {
      return null;
    }
  }

  private async cleanupVideoDownloadParts(temporary: string): Promise<void> {
    await unlink(temporary).catch(() => undefined);
    const directory = path.dirname(temporary);
    const prefix = `${path.basename(temporary)}.chunk-`;
    const entries = await readdir(directory, { withFileTypes: true }).catch(() => []);
    await Promise.all(
      entries
        .filter((entry) => entry.isFile() && entry.name.startsWith(prefix))
        .map((entry) => unlink(path.join(directory, entry.name)).catch(() => undefined)),
    );
  }

  private async downloadVideoRangeChunk(
    url: string,
    chunkPath: string,
    start: number,
    end: number,
  ): Promise<void> {
    const expectedSize = end - start + 1;
    let lastError: unknown;
    for (let attempt = 0; attempt < VIDEO_DOWNLOAD_CHUNK_RETRIES; attempt++) {
      let existingSize = (await stat(chunkPath).catch(() => ({ size: 0 }))).size;
      if (existingSize > expectedSize) {
        await unlink(chunkPath).catch(() => undefined);
        existingSize = 0;
      }
      if (existingSize === expectedSize) return;
      const requestStart = start + existingSize;
      try {
        const response = await fetch(url, {
          headers: {
            Accept: "video/mp4,video/*;q=0.9,*/*;q=0.5",
            "User-Agent":
              "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/158.0.0.0 Safari/537.36",
            Range: `bytes=${requestStart}-${end}`,
          },
          signal: AbortSignal.timeout(120_000),
        });
        if (response.status !== 206 || !response.body) {
          throw new Error(`Range 请求返回 ${response.status}`);
        }
        const contentRange = response.headers.get("content-range") || "";
        if (!new RegExp(`^bytes\\s+${requestStart}-${end}/`, "i").test(contentRange)) {
          throw new Error(`Range 响应不匹配：${contentRange || "无 Content-Range"}`);
        }
        let transferred = 0;
        const counter = new Transform({
          transform(chunk, _encoding, callback) {
            transferred += chunk.length;
            callback(null, chunk);
          },
        });
        await pipeline(
          Readable.fromWeb(response.body as Parameters<typeof Readable.fromWeb>[0]),
          counter,
          createWriteStream(chunkPath, { flags: existingSize > 0 ? "a" : "w" }),
        );
        const finalSize = (await stat(chunkPath)).size;
        if (finalSize === expectedSize) return;
        lastError = new Error(
          `分片不完整：${finalSize}/${expectedSize} bytes（本次 ${transferred} bytes）`,
        );
      } catch (error) {
        lastError = error;
        const currentSize = (await stat(chunkPath).catch(() => ({ size: 0 }))).size;
        if (currentSize >= expectedSize) return;
      }
    }
    throw lastError instanceof Error
      ? lastError
      : new Error(`视频分片下载失败：${start}-${end}`);
  }

  private async downloadVideoInParallel(
    url: string,
    temporary: string,
    totalSize: number,
  ): Promise<void> {
    const chunkCount = Math.ceil(totalSize / VIDEO_DOWNLOAD_CHUNK_SIZE);
    const chunkPaths = Array.from({ length: chunkCount }, (_, index) =>
      `${temporary}.chunk-${String(index).padStart(4, "0")}`,
    );
    let nextIndex = 0;
    let completed = 0;
    log(
      `视频并行下载：${(totalSize / 1024 / 1024).toFixed(1)} MB，${chunkCount} 个分片，并发 ${VIDEO_DOWNLOAD_CONCURRENCY}`,
    );
    const worker = async (): Promise<void> => {
      for (;;) {
        const index = nextIndex++;
        if (index >= chunkCount) return;
        const start = index * VIDEO_DOWNLOAD_CHUNK_SIZE;
        const end = Math.min(totalSize - 1, start + VIDEO_DOWNLOAD_CHUNK_SIZE - 1);
        await this.downloadVideoRangeChunk(url, chunkPaths[index], start, end);
        completed++;
        debug(`视频分片完成 ${completed}/${chunkCount}`);
      }
    };
    await Promise.all(
      Array.from(
        { length: Math.min(VIDEO_DOWNLOAD_CONCURRENCY, chunkCount) },
        worker,
      ),
    );

    await unlink(temporary).catch(() => undefined);
    try {
      for (const [index, chunkPath] of chunkPaths.entries()) {
        await pipeline(
          createReadStream(chunkPath),
          createWriteStream(temporary, { flags: index === 0 ? "w" : "a" }),
        );
      }
      const finalSize = (await stat(temporary)).size;
      if (finalSize !== totalSize) {
        throw new Error(`合并后大小不一致：${finalSize}/${totalSize} bytes`);
      }
    } catch (error) {
      await unlink(temporary).catch(() => undefined);
      throw error;
    }
    await Promise.all(chunkPaths.map((chunkPath) => unlink(chunkPath).catch(() => undefined)));
    log(`视频下载完成：${(totalSize / 1024 / 1024).toFixed(1)} MB`);
  }

  async download(url: string, filePath: string): Promise<void> {
    await mkdir(path.dirname(filePath), { recursive: true });
    const temporary = `${filePath}.part`;
    const metadataPath = `${filePath}.part.json`;
    try {
      let offset = 0;
      let metadata: {
        url?: string;
        mode?: "parallel" | "sequential";
        totalSize?: number;
        chunkSize?: number;
      } = {};
      try {
        metadata = await readJson(metadataPath);
        if (metadata.url !== url) {
          await this.cleanupVideoDownloadParts(temporary);
          offset = 0;
        } else if (
          metadata.mode === "parallel" &&
          Number.isSafeInteger(metadata.totalSize) &&
          Number(metadata.totalSize) > 0 &&
          metadata.chunkSize === VIDEO_DOWNLOAD_CHUNK_SIZE
        ) {
          await this.downloadVideoInParallel(
            url,
            temporary,
            Number(metadata.totalSize),
          );
          await rename(temporary, filePath);
          await unlink(metadataPath).catch(() => undefined);
          return;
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

      if (offset === 0) {
        const totalSize = await this.probeVideoRangeSupport(url);
        if (totalSize && totalSize >= VIDEO_DOWNLOAD_CHUNK_SIZE * 2) {
          await writeJsonAtomic(metadataPath, {
            url,
            mode: "parallel",
            totalSize,
            chunkSize: VIDEO_DOWNLOAD_CHUNK_SIZE,
          });
          await this.downloadVideoInParallel(url, temporary, totalSize);
          await rename(temporary, filePath);
          await unlink(metadataPath).catch(() => undefined);
          return;
        }
      }
      await writeJsonAtomic(metadataPath, { url, mode: "sequential" });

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
      if (await cached.ensureTabManagerInitialized()) return cached;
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
        if (await api.ensureTabManagerInitialized()) {
          log(`profile 浏览器已就绪：${profile.name}`);
          return api;
        }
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

async function saveFacebookReelsComposerUrl(
  accountsPath: string,
  username: string,
  pageId: string,
  composerUrl: string,
): Promise<void> {
  await withFacebookAccountsLock(accountsPath, async () => {
    const accounts = await readJson<AccountsFile>(accountsPath);
    const account = accounts.facebook.find((item) => item.username === username);
    if (!account) {
      throw new AppError("ACCOUNT_NOT_FOUND", `accounts.json 中找不到 Facebook 账号 ${username}`);
    }
    account.reelsComposerUrls ||= {};
    if (account.reelsComposerUrls[pageId] === composerUrl) return;
    account.reelsComposerUrls[pageId] = composerUrl;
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

function isFacebookCopyrightRejected(error: unknown): boolean {
  return (
    error instanceof AppError &&
    error.code === "FACEBOOK_COPYRIGHT_REJECTED"
  );
}

function shanghaiDateString(date: Date): string {
  const parts = new Intl.DateTimeFormat("en-CA", {
    timeZone: "Asia/Shanghai",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
  }).formatToParts(date);
  const partValue = (type: Intl.DateTimeFormatPartTypes) =>
    parts.find((part) => part.type === type)?.value || "";
  return `${partValue("year")}-${partValue("month")}-${partValue("day")}`;
}

function currentShanghaiDate(): string {
  return shanghaiDateString(new Date());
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
        const raw = String(
          el.getAttribute('aria-label') ||
          el.getAttribute('title') ||
          el.getAttribute('data-label') ||
          el.value ||
          el.getAttribute('name') ||
          el.innerText ||
          ''
        ).trim();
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

async function clickFacebookStructuralAction(
  api: PinchTabApi,
  preference: "first" | "primary" | "secondary" | "submit" | "option-last",
): Promise<boolean> {
  return api.evaluate<boolean>(`(() => {
    const visible = (el) => {
      const style = getComputedStyle(el);
      return el.getClientRects().length > 0 &&
        style.display !== 'none' &&
        style.visibility !== 'hidden' &&
        style.pointerEvents !== 'none' &&
        Number(style.opacity || 1) > 0.05 &&
        !el.disabled &&
        el.getAttribute('aria-disabled') !== 'true';
    };
    const dialogs = [...document.querySelectorAll(
      '[role="dialog"], [role="alertdialog"], [aria-modal="true"]'
    )].filter(visible);
    const scope = dialogs.at(-1) || document.querySelector('[role="main"]') || document;
    const controls = [...scope.querySelectorAll(
      'button, [role="button"], input[type="submit"], input[type="button"]'
    )].filter(visible);
    const options = [...scope.querySelectorAll(
      'input[type="radio"], input[type="checkbox"], [role="radio"], [role="checkbox"]'
    )].filter(visible);
    const submit = controls.find((el) =>
      el.matches('button[type="submit"], input[type="submit"]')
    );
    const target =
      ${JSON.stringify(preference)} === 'submit'
        ? submit
        : ${JSON.stringify(preference)} === 'option-last'
          ? options.at(-1)
        : ${JSON.stringify(preference)} === 'first'
          ? controls[0]
          : ${JSON.stringify(preference)} === 'secondary'
            ? controls[Math.max(0, controls.length - 2)]
            : controls.at(-1);
    if (!target) return false;
    target.click();
    return true;
  })()`);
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
    const preferred = candidates.find((el) =>
      el.closest('[role="dialog"], [aria-modal="true"], [data-state="open"]')
    ) || candidates[0];
    return cssPath(preferred);
  })()`);
  if (!selector) return false;
  await api.humanClick(selector).catch(() => undefined);
  await sleep(300);
  return true;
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
      const tag = node.tagName.toLowerCase();
      const attributes = [
        'data-testid',
        'data-test',
        'data-qa',
        'data-menu-list',
        'data-slot',
        'name',
        'aria-label',
        'placeholder',
        'alt',
        'title',
        'href',
      ];
      for (const attribute of attributes) {
        const value = node.getAttribute(attribute);
        if (!value) continue;
        const selector = tag + '[' + attribute + '=' + JSON.stringify(value) + ']';
        if (document.querySelectorAll(selector).length === 1) return selector;
      }
      const role = node.getAttribute('role');
      if (role) {
        const selector = tag + '[role=' + JSON.stringify(role) + ']';
        if (document.querySelectorAll(selector).length === 1) return selector;
      }
      const existing = node.getAttribute('data-codex-target');
      if (existing) return '[data-codex-target=' + JSON.stringify(existing) + ']';
      const root = document.documentElement;
      const sequence = Number(root.dataset.codexTargetSequence || '0') + 1;
      root.dataset.codexTargetSequence = String(sequence);
      const marker = 'target-' + sequence;
      node.setAttribute('data-codex-target', marker);
      return '[data-codex-target=' + JSON.stringify(marker) + ']';
    }
  `;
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

async function returnToWangTaskCenter(api: PinchTabApi): Promise<void> {
  const clicked = await api.evaluate<{
    clicked: boolean;
    buttonCount: number;
  }>(`(() => {
    const logo = [...document.querySelectorAll('img[data-nimg]')]
      .find((image) => !image.closest('main'));
    let header = logo?.parentElement;
    for (let depth = 0; header && depth < 6; depth++) {
      if (header.querySelectorAll('button').length >= 2) break;
      header = header.parentElement;
    }
    const buttons = header ? [...header.querySelectorAll('button')] : [];
    const taskCenter = buttons[0];
    if (!taskCenter) return { clicked: false, buttonCount: buttons.length };
    taskCenter.click();
    return { clicked: true, buttonCount: buttons.length };
  })()`);
  if (!clicked.clicked) {
    throw new AppError(
      "WANG_TASK_CENTER_NOT_FOUND",
      `王牌智媒顶部导航找不到任务中心按钮（可见导航按钮 ${clicked.buttonCount} 个）`,
    );
  }
  await api.waitForExpression(
    `location.pathname === '/h5/next/abroad/home' &&
     ${WANG_CARD_POSTERS_EXPRESSION}.length > 0`,
    30_000,
    "通过任务中心返回王牌短剧列表",
  );
}

const wangTodayHotFilterLogged = new WeakSet<PinchTabApi>();

async function clickWangEnglishFilter(api: PinchTabApi): Promise<void> {
  const alreadyApplied = await api.evaluate<boolean>(`(() => {
    if (document.documentElement.dataset.codexWangEnglishFilter === '1') return true;
    const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const english = [...document.querySelectorAll('main div, main span')]
      .filter((el) =>
        visible(el) &&
        clean(el.innerText || el.textContent) === '英语' &&
        !el.closest('article')
      )
      .find((el) => {
        const group = el.parentElement;
        if (!group || group.children.length < 12) return false;
        const labels = [...group.children].map((child) => clean(child.innerText));
        return labels.length >= 12 &&
          labels.every((label) => label.length > 0 && label.length <= 12);
      });
    const sibling = english?.parentElement?.children[1];
    if (!english || !sibling) return false;
    return getComputedStyle(english).color !== getComputedStyle(sibling).color;
  })()`);
  if (alreadyApplied) {
    debug("王牌智媒英语筛选已应用，跳过重复操作");
    return;
  }

  const clicked = await api.evaluate<boolean>(`(() => {
    const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const english = [...document.querySelectorAll('main div, main span')]
      .filter((el) =>
        visible(el) &&
        clean(el.innerText || el.textContent) === '英语' &&
        !el.closest('article')
      )
      .find((el) => {
        const group = el.parentElement;
        if (!group || group.children.length < 12) return false;
        const labels = [...group.children].map((child) => clean(child.innerText));
        return labels.length >= 12 &&
          labels.every((label) => label.length > 0 && label.length <= 12);
      });
    if (!english) return false;
    english.click();
    return true;
  })()`);
  if (!clicked) {
    throw new AppError(
      "WANG_ENGLISH_FILTER_NOT_FOUND",
      "王牌智媒找不到英语语言筛选",
    );
  }
  await api.waitForExpression(
    `(() => {
      if (document.documentElement.dataset.codexWangEnglishFilter === '1') return true;
      const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      };
      const english = [...document.querySelectorAll('main div, main span')]
        .filter((el) =>
          visible(el) &&
          clean(el.innerText || el.textContent) === '英语' &&
          !el.closest('article')
        )
        .find((el) => {
          const group = el.parentElement;
          if (!group || group.children.length < 12) return false;
          const labels = [...group.children].map((child) => clean(child.innerText));
          return labels.length >= 12 &&
            labels.every((label) => label.length > 0 && label.length <= 12);
        });
      const sibling = english?.parentElement?.children[1];
      if (!english || !sibling ||
        getComputedStyle(english).color === getComputedStyle(sibling).color) {
        return false;
      }
      document.documentElement.dataset.codexWangEnglishFilter = '1';
      return true;
    })()`,
    5_000,
    "王牌智媒英语筛选生效",
  );
  log("已选择王牌智媒英语筛选");
}

async function clickWangTodayHotFilter(
  api: PinchTabApi,
): Promise<void> {
  const alreadyApplied = await api.evaluate<boolean>(`(() => {
    if (document.documentElement.dataset.codexWangHotFilter === '1') return true;
    const headers = ${WANG_CARD_HEADERS_EXPRESSION};
    return headers.length > 0 && headers.every((header) => header.includes('爆款'));
  })()`);
  if (alreadyApplied) {
    debug("王牌智媒今日爆款筛选已应用，跳过重复操作");
    return;
  }

  await api.waitForExpression(
    `(() => {
      const buttons = [...document.querySelectorAll('main button')]
        .filter((button) => button.querySelector('img[data-nimg]'));
      return [...new Set(buttons.map((button) => button.parentElement))]
        .some((group) => group && [...group.querySelectorAll('button')]
          .filter((button) => button.querySelector('img[data-nimg]')).length >= 2);
    })()`,
    15_000,
    "王牌智媒爆款排序下拉按钮",
  );

  let menuReady = false;
  for (let attempt = 0; attempt < 3 && !menuReady; attempt++) {
    await api.evaluate<boolean>(`(() => {
      const buttons = [...document.querySelectorAll('main button')]
        .filter((button) => button.querySelector('img[data-nimg]'));
      const group = [...new Set(buttons.map((button) => button.parentElement))]
        .find((item) => item && [...item.querySelectorAll('button')]
          .filter((button) => button.querySelector('img[data-nimg]')).length >= 2);
      const triggers = group
        ? [...group.querySelectorAll('button')]
          .filter((button) => button.querySelector('img[data-nimg]'))
        : [];
      const trigger = triggers[1];
      if (!trigger) return false;
      trigger.click();
      return true;
    })()`);
    menuReady = await api.waitForExpression(
      `[...document.querySelectorAll('[role="menu"][data-menu-list="true"]')].some(
        (menu) => menu.getClientRects().length > 0 &&
          menu.querySelectorAll(':scope > [role="menuitem"]').length === 4
      )`,
      4_000,
      "王牌智媒爆款排序菜单",
    ).then(() => true).catch(() => false);
    if (!menuReady) await sleep(600);
  }
  if (!menuReady) {
    throw new AppError(
      "WANG_TODAY_HOT_MENU_NOT_OPENED",
      "王牌智媒爆款排序菜单连续三次未展开",
    );
  }

  const selected = await api.evaluate<boolean>(`(() => {
    const menu = [...document.querySelectorAll('[role="menu"][data-menu-list="true"]')]
      .find((item) =>
        item.getClientRects().length > 0 &&
        item.querySelectorAll(':scope > [role="menuitem"]').length === 4
      );
    const item = menu?.querySelectorAll(':scope > [role="menuitem"]')[1];
    if (!item) return false;
    (item.firstElementChild || item).click();
    return true;
  })()`);
  if (!selected) {
    throw new AppError(
      "WANG_TODAY_HOT_OPTION_NOT_FOUND",
      "王牌智媒爆款排序菜单找不到第 2 个选项",
    );
  }
  let menuClosed = await api.waitForExpression(
    `![...document.querySelectorAll('[role="menu"][data-menu-list="true"]')]
      .some((menu) => menu.getClientRects().length > 0)`,
    4_000,
    "王牌智媒今日爆款筛选菜单关闭",
  ).then(() => true).catch(() => false);
  if (!menuClosed) {
    await api.action({ kind: "press", key: "Escape" }).catch(() => undefined);
    menuClosed = await api.waitForExpression(
      `![...document.querySelectorAll('[role="menu"][data-menu-list="true"]')]
        .some((menu) => menu.getClientRects().length > 0)`,
      3_000,
      "王牌智媒今日爆款筛选菜单收起",
    ).then(() => true).catch(() => false);
  }
  if (!menuClosed) {
    warn("王牌智媒今日爆款已选择，排序菜单动画未结束，继续读取结果");
  }
  const hotCardsApplied = await api.waitForExpression(
    `(() => {
      const headers = ${WANG_CARD_HEADERS_EXPRESSION};
      return headers.length > 0 && headers.every((header) => header.includes('爆款'));
    })()`,
    10_000,
    "王牌智媒今日爆款结果更新",
  ).then(() => true).catch(() => false);
  if (!hotCardsApplied) {
    await api.waitForNetworkIdle(3_000).catch(() => undefined);
  }
  await api.evaluate<boolean>(`(() => {
    document.documentElement.dataset.codexWangHotFilter = '1';
    return true;
  })()`);
  if (wangTodayHotFilterLogged.has(api)) {
    debug("王牌智媒今日爆款筛选保持选中");
  } else {
    wangTodayHotFilterLogged.add(api);
    log("已切换王牌智媒今日爆款筛选");
  }
}

async function extractDramaCards(
  api: PinchTabApi,
): Promise<Array<{ index: number; title: string; text: string }>> {
  return api.evaluate<
    Array<{ index: number; title: string; text: string; language: string }>
  >(`(() => {
    const clean = (s) => (s || '').replace(/\\s+/g, ' ').trim();
    const languages = ${JSON.stringify(WANG_LANGUAGES)};
    return ${WANG_CARD_POSTERS_EXPRESSION}.map((poster, index) => {
      const card = poster.parentElement?.parentElement?.parentElement;
      if (!card) return null;
      const header = clean(card.children[0]?.innerText || '');
      const language = languages.find((item) => header.includes(item)) || '';
      const title = clean(poster.alt || '');
      card.setAttribute('data-codex-wang-card', '1');
      card.setAttribute('data-codex-wang-card-title', title);
      return { index, title, text: clean(card.innerText), language };
    }).filter((item) => item && item.title && item.language === '英语');
  })()`);
}

async function clickNextDramaPage(api: PinchTabApi): Promise<boolean> {
  const clicked = await api.evaluate<boolean>(`(() => {
    const icon = [...document.querySelectorAll('[aria-label="right"]')]
      .find((el) => {
        const rect = el.getBoundingClientRect();
        return rect.width > 1 && rect.height > 1;
      });
    if (!icon) return false;
    const target =
      icon.closest('li[tabindex="0"], button, [role="button"]') ||
      icon.parentElement;
    if (!target ||
      target.getAttribute('aria-disabled') === 'true' ||
      target.hasAttribute('disabled')) {
      return false;
    }
    target.click();
    return true;
  })()`);
  if (!clicked) return false;
  const before = await api.evaluate<string>(
    `${WANG_CARD_POSTERS_EXPRESSION}.map((image) => image.alt).join('|')`,
  );
  await api.waitForExpression(
    `${WANG_CARD_POSTERS_EXPRESSION}.map((image) => image.alt).join('|') !== ${JSON.stringify(before)}`,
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
    promotionText: string;
    promotionLink: string;
  }>(`(() => {
    const clean = (s) => (s || '').replace(/\\r/g, '').trim();
    const allText = clean(document.body.innerText);
    const links = [...allText.matchAll(/https:\\/\\/[^\\s]+/g)].map((m) => m[0]);
    const promotionLink = links.find((item) => item.includes('/ab_short/')) || '';
    const compatibleCopy = [...document.querySelectorAll('main div, main span, main p')]
      .filter((el) => {
        const text = clean(el.innerText || '');
        return el.children.length === 0 &&
          text.length > 80 &&
          text.includes('/ab_short/');
      })
      .sort((left, right) =>
        clean(right.innerText || '').length - clean(left.innerText || '').length
      );
    const promotionText = clean(compatibleCopy[0]?.innerText || '');
    return { promotionText, promotionLink };
  })()`);
  const detailUrl = await api.url();
  const title = cleanText(new URL(detailUrl).searchParams.get("title") || "");
  if (!title || !data.promotionText) {
    throw new AppError(
      "PROMOTION_EXTRACT_FAILED",
      "未从王牌智媒任务详情提取到短剧英文名称或推广文案",
      { detailUrl },
    );
  }
  return { title, ...data, detailUrl };
}

async function extractWangFirstEpisodeVideoUrl(
  api: PinchTabApi,
): Promise<string> {
  await api.waitForExpression(
    `(() => {
      const video = document.querySelector('video[mediatype="video"]') ||
        document.querySelector('video');
      const src = video?.currentSrc || video?.src ||
        video?.querySelector('source')?.src || '';
      return /^https?:\\/\\//i.test(src);
    })()`,
    30_000,
    "王牌智媒第一集视频地址",
  );
  const url = await api.evaluate<string | null>(`(() => {
    const video = document.querySelector('video[mediatype="video"]') ||
      document.querySelector('video');
    const src = video?.currentSrc || video?.src ||
      video?.querySelector('source')?.src || '';
    return /^https?:\\/\\//i.test(src) ? src : null;
  })()`);
  if (!url) {
    throw new AppError(
      "WANG_FIRST_EPISODE_VIDEO_NOT_FOUND",
      "王牌智媒任务详情中找不到第一集视频地址",
    );
  }
  return url;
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
  await clickWangEnglishFilter(api);
  await clickWangTodayHotFilter(api);
  await api.waitForExpression(
    `${WANG_CARD_POSTERS_EXPRESSION}.length > 0`,
    10_000,
    "王牌智媒短剧卡片",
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
      let navigatedToDetail = false;
      for (let attempt = 0; attempt < 4 && !navigatedToDetail; attempt++) {
        try {
          const clicked = await api.evaluate<boolean>(`(() => {
            const clean = (value) =>
              (value || '').replace(/\\s+/g, ' ').trim();
            const poster = ${WANG_CARD_POSTERS_EXPRESSION}
              .find((image) => clean(image.alt) === ${JSON.stringify(card.title)});
            const target = poster?.parentElement;
            if (!target) return false;
            target.click();
            return true;
          })()`);
          if (!clicked) {
            throw new AppError(
              "PROMOTION_CARD_NOT_FOUND",
              `短剧“${card.title}”的推广卡片已从页面消失`,
            );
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
        `location.pathname.includes('/taskDetail') &&
         (document.body?.innerText || '').includes('/ab_short/')`,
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
        await returnToWangTaskCenter(api);
        debug("已通过任务中心返回王牌短剧列表");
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
  const loginStateExpression = `(() => {
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const clean = (value) => String(value || '').replace(/\\s+/g, '').toLocaleLowerCase();
    const hasLoginPage = !!document.querySelector('#email');
    const hasSearch = !!document.querySelector(
      'input[placeholder="搜索 广告文案/广告主名称/包名/开发者名称/投放主页"]'
    );
    const hasLoginCta = [...document.querySelectorAll('button, [role="button"], a')].some((el) => {
      if (!visible(el)) return false;
      return /^(登录|登录\\/注册|login|log\\s*in|sign\\s*in)$/.test(
          clean(el.innerText || el.getAttribute('aria-label') || el.getAttribute('title')),
        );
    });
    return { hasLoginPage, hasSearch, hasLoginCta };
  })()`;
  await api.navigate(BIGSPY_AD_LIBRARY_URL);
  await api.waitForExpression(
    `document.readyState === 'complete' && (() => {
      const state = ${loginStateExpression};
      return state.hasLoginPage || state.hasSearch || state.hasLoginCta;
    })()`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "BigSpy 广告库或登录页",
  );

  let loginState = await api.evaluate<{
    hasLoginPage: boolean;
    hasSearch: boolean;
    hasLoginCta: boolean;
  }>(loginStateExpression);
  if (loginState.hasSearch && !loginState.hasLoginPage && !loginState.hasLoginCta) {
    await sleep(500);
    loginState = await api.evaluate(loginStateExpression);
  }
  let needsLogin = loginState.hasLoginPage || loginState.hasLoginCta;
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
    const loginButtonSelector = await api.evaluate<string | null>(`(() => {
      ${cssPathFunction()}
      const password = document.querySelector('#password');
      const scope = password?.closest('form') || document;
      const buttons = [...scope.querySelectorAll('button, [role="button"], input[type="submit"]')]
        .filter((button) => {
          const rect = button.getBoundingClientRect();
          return rect.width >= 60 && rect.height >= 24 &&
            !button.disabled &&
            button.getAttribute('aria-disabled') !== 'true';
        });
      buttons.sort((left, right) => {
        const a = left.getBoundingClientRect();
        const b = right.getBoundingClientRect();
        return b.width * b.height - a.width * a.height;
      });
      return buttons[0] ? cssPath(buttons[0]) : null;
    })()`);
    if (!loginButtonSelector) {
      throw new AppError("BIGSPY_LOGIN_BUTTON_NOT_FOUND", "BigSpy 登录页找不到登录按钮");
    }
    await clickAndWaitForCondition(
      api,
      loginButtonSelector,
      `!location.pathname.includes('/login') && !document.querySelector('#password')`,
      60000,
    );
    debug("BigSpy 登录成功");
  }

  if (!(await api.url()).includes("/adspy/")) {
    await api.navigate(BIGSPY_AD_LIBRARY_URL);
  }
  await api.waitForExpression(
    `document.readyState === 'complete' && (() => {
      const state = ${loginStateExpression};
      return state.hasSearch && !state.hasLoginCta && !state.hasLoginPage;
    })()`,
    60000,
    "BigSpy 登录态广告库",
  );
  if (await api.evaluate<boolean>(`!!document.querySelector('#email')`)) {
    throw new AppError("BIGSPY_LOGIN_FAILED", "BigSpy 登录后仍回到登录页");
  }
}

async function applyBigSpyFilters(
  api: PinchTabApi,
  title: string,
): Promise<boolean> {
  await api.waitForExpression(
    `(() => {
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      };
      return [...document.querySelectorAll('button[data-selected]')]
        .filter(visible).length >= 3;
    })()`,
    15_000,
    "BigSpy 筛选控件",
  );
  const toolSelected = await api.evaluate<boolean>(`(() => {
    ${cssPathFunction()}
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const tools = [...document.querySelectorAll('button[data-selected]')].filter(visible);
    const tool = tools[2];
    if (!tool) return false;
    tool.setAttribute('data-codex-bigspy-tool', '1');
    return tool.getAttribute('data-selected') === 'true';
  })()`);
  if (!(await api.evaluate<boolean>(
    `!!document.querySelector('[data-codex-bigspy-tool="1"]')`,
  ))) {
    throw new AppError("BIGSPY_TOOL_FILTER_NOT_FOUND", "BigSpy 找不到工具栏筛选按钮");
  }

  const toolSelectedExpression =
    `document.querySelector('[data-codex-bigspy-tool="1"]')?.getAttribute('data-selected') === 'true'`;
  if (!toolSelected) {
    await api.evaluate<boolean>(`(() => {
      const tool = document.querySelector('[data-codex-bigspy-tool="1"]');
      if (!tool) return false;
      tool.click();
      return true;
    })()`);
    await api.waitForExpression(
      toolSelectedExpression,
      10_000,
      "BigSpy 工具栏筛选选中",
    );
  }
  await api.waitForExpression(
    `(() => {
      const input = document.querySelector('#is_theater');
      const label = input?.closest('label');
      if (!input || !label) return false;
      const rect = label.getBoundingClientRect();
      const style = getComputedStyle(label);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    })()`,
    10_000,
    "BigSpy 短剧筛选项渲染",
  );

  const shortDramaChecked = () =>
    api.evaluate<boolean>(
      `(() => !!document.querySelector('#is_theater')?.checked)()`,
    );
  if (!(await shortDramaChecked())) {
    const clicked = await api.evaluate<boolean>(`(() => {
      const input = document.querySelector('#is_theater');
      const target = input?.closest('label') || input;
      if (!target) return false;
      target.click();
      return true;
    })()`);
    if (!clicked) {
      throw new AppError(
        "BIGSPY_SHORT_DRAMA_FILTER_NOT_FOUND",
        "BigSpy 工具栏布局中找不到短剧筛选项",
      );
    }
    await api.waitForExpression(
      `(() => document.querySelector('#is_theater')?.checked === true)()`,
      5_000,
      "BigSpy 短剧筛选勾选",
    );
  }
  await api.action({ kind: "press", key: "Escape" }).catch(() => undefined);
  const selector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const usable = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width >= 300 && rect.height >= 18 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        Number(style.opacity || 1) > 0.05 &&
        !el.disabled && !el.readOnly;
    };
    const preferred = document.querySelector('[data-testid="keyword-search-input"]');
    if (preferred && usable(preferred)) return cssPath(preferred);
    const candidates = [...document.querySelectorAll('input[type="text"], input:not([type])')]
      .filter(usable);
    candidates.sort(
      (left, right) =>
        right.getBoundingClientRect().width - left.getBoundingClientRect().width,
    );
    return candidates.length ? cssPath(candidates[0]) : null;
  })()`);
  if (!selector) {
    throw new AppError("BIGSPY_SEARCH_INPUT_NOT_FOUND", "BigSpy 页面找不到可见搜索框");
  }
  if (process.env.PINCHTAB_DEBUG === "1") {
    debug(`BigSpy 搜索框：${selector}`);
  }
  const valueWritten = () =>
    api.waitForExpression(
      `(() => {
        const el = document.querySelector(${JSON.stringify(selector)});
        return !!el && String(el.value || '').trim() === ${JSON.stringify(title)};
      })()`,
      4_000,
      "BigSpy 关键词已写入",
    ).then(() => true).catch(() => false);

  let inputWritten = false;
  try {
    await api.fill(selector, title);
    inputWritten = await valueWritten();
  } catch {
    // Fall through to pointer and native input strategies.
  }
  if (!inputWritten) {
    try {
      await api.focusControl(selector);
      await api.typeFocused(title, selector);
      inputWritten = await valueWritten();
    } catch {
      // Fall through to native value assignment.
    }
  }
  if (!inputWritten) {
    debug("BigSpy 搜索框改用原生输入事件写入关键词");
    await api.setInputValue(selector, title);
    inputWritten = await valueWritten();
  }
  if (!inputWritten) {
    throw new AppError("BIGSPY_SEARCH_VALUE_NOT_SET", "BigSpy 搜索关键词写入未生效");
  }
  const searchSubmission = await api.evaluate<{
    submitted: boolean;
    method: string;
    targetText: string;
  }>(`(() => {
    const input = document.querySelector(${JSON.stringify(selector)});
    if (!input) return { submitted: false, method: 'none', targetText: '' };
    const visible = (el) => {
      const style = getComputedStyle(el);
      return el.getClientRects().length > 0 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        Number(style.opacity || 1) > 0.05 &&
        style.pointerEvents !== 'none' &&
        !el.disabled && el.getAttribute('aria-disabled') !== 'true';
    };
    const form = input.closest('form');
    let holder = input.parentElement;
    let target = null;
    for (let depth = 0; holder && depth < 6; depth++, holder = holder.parentElement) {
      const controls = [...holder.querySelectorAll(
        'button, [role="button"], input[type="submit"], input[type="button"]'
      )].filter(visible);
      const external = controls.filter((el) =>
        el !== input && !input.parentElement?.contains(el)
      );
      if (external.length === 1) {
        target = external[0];
        break;
      }
      if (holder === form) break;
    }
    if (!target && form) {
      target = form.querySelector('button[type="submit"], input[type="submit"]');
    }
    if (target) {
      const targetText = (target.innerText || target.value || '').replace(/\\s+/g, ' ').trim();
      target.click();
      return { submitted: true, method: 'button', targetText };
    }
    if (form) {
      form.requestSubmit();
      return { submitted: true, method: 'form', targetText: '' };
    }
    return { submitted: false, method: 'none', targetText: '' };
  })()`);
  if (!searchSubmission.submitted) {
    throw new AppError("BIGSPY_SEARCH_BUTTON_NOT_FOUND", "BigSpy 找不到搜索框附近的搜索按钮");
  }
  debug(
    `BigSpy 搜索已提交（${searchSubmission.method}${searchSubmission.targetText ? `：${searchSubmission.targetText}` : ""}）`,
  );
  const searchOutcomeReady = `(() => {
    const text = document.body?.innerText || '';
    const lower = text.toLocaleLowerCase();
    const quotaExhausted = text.includes('今日搜索次数已用完');
    const explicitNoResult =
      /暂无数据|暂无内容|没有找到|未找到相关|无搜索结果|nothing found|no results? found|no data/i.test(text);
    const targetResult =
      lower.includes(${JSON.stringify(title.toLocaleLowerCase())}) &&
      text.includes('人气值');
    return quotaExhausted || explicitNoResult || targetResult;
  })()`;
  await api.waitForExpression(
    searchOutcomeReady,
    BIGSPY_SEARCH_OUTCOME_TIMEOUT_MS,
    `BigSpy 搜索完成状态：${title}`,
  ).catch(() => undefined);
  const searchResultText = await api.bodyText();
  const searchOutcome = await api.evaluate<{
    quotaExhausted: boolean;
    explicitNoResult: boolean;
    targetResult: boolean;
  }>(`(() => {
    const text = document.body?.innerText || '';
    const lower = text.toLocaleLowerCase();
    return {
      quotaExhausted: text.includes('今日搜索次数已用完'),
      explicitNoResult:
        /暂无数据|暂无内容|没有找到|未找到相关|无搜索结果|nothing found|no results? found|no data/i.test(text),
      targetResult:
        lower.includes(${JSON.stringify(title.toLocaleLowerCase())}) &&
        text.includes('人气值'),
    };
  })()`);
  const quotaExhausted =
    searchOutcome.quotaExhausted || searchResultText.includes("今日搜索次数已用完");
  if (quotaExhausted) {
    await dismissTopLevelPopup(api);
    throw new AppError(
      "BIGSPY_DAILY_SEARCH_LIMIT",
      `BigSpy 今日搜索次数已用完，跳过短剧“${title}”`,
    );
  }
  if (!searchOutcome.targetResult || searchOutcome.explicitNoResult) {
    throw new AppError(
      "BIGSPY_NO_RESULTS",
      `BigSpy 搜索后没有目标短剧素材：${title}`,
    );
  }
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
    const activeQuery = clean(
      document.querySelector('[data-testid="keyword-search-input"]')?.value || ''
    ).toLocaleLowerCase();
    const acceptsSearchResults =
      ${allowUntargeted} || (!!target && activeQuery === target);
    return [...document.querySelectorAll('[data-testid="ad-list-grid"] article')]
      .map((article, index) => {
        const text = clean(article.innerText || article.textContent || '');
        const match = text.match(/人气值\\s*([0-9.,]+\\s*(?:万|亿|[kK])?)/);
        const matchesTarget = text.toLocaleLowerCase().includes(target);
        return {
          index,
          title: matchesTarget || acceptsSearchResults
            ? ${JSON.stringify(cleanText(targetTitle))}
            : '',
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

async function openBigSpyCreative(
  api: PinchTabApi,
  card: BigSpyCard,
  options: CliOptions,
): Promise<void> {
  const selector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const articles = [...document.querySelectorAll('[data-testid="ad-list-grid"] article')];
    const targetArticle = articles[${card.index}] ||
      (articles.length === 1 ? articles[0] : null);
    if (!targetArticle) return null;
    const buttons = [...targetArticle.querySelectorAll('button, [role="button"]')]
      .filter((button) => button.getClientRects().length > 0);
    const button =
      buttons.find((item) => !!item.getAttribute('aria-label')) ||
      buttons[0];
    return button ? cssPath(button) : null;
  })()`);
  if (!selector) {
    throw new AppError("BIGSPY_CREATIVE_BUTTON_NOT_FOUND", "BigSpy 首屏结果中找不到素材详情按钮");
  }
  const creativeOpenedExpression = `(() => {
    const visibleVideo = [...document.querySelectorAll('video')]
      .some((video) => video.getClientRects().length > 0);
    const visibleModal = [...document.querySelectorAll(
      '[role="dialog"][aria-modal="true"]'
    )].some((el) => el.getClientRects().length > 0);
    return visibleVideo && visibleModal;
  })()`;
  try {
    await api.clickCenter(selector);
    await api.waitForExpression(
      creativeOpenedExpression,
      8000,
      "BigSpy 素材详情弹窗",
    );
  } catch {
    try {
      await api.humanClick(selector);
      await api.waitForExpression(
        creativeOpenedExpression,
        8000,
        "BigSpy 素材详情弹窗",
      );
    } catch {
      const clicked = await api.evaluate<boolean>(`(() => {
        const button = document.querySelector(${JSON.stringify(selector)});
        if (!button) return false;
        button.click();
        return true;
      })()`);
      if (!clicked) {
        throw new AppError("BIGSPY_CREATIVE_CLICK_FAILED", "BigSpy 素材详情按钮无法点击");
      }
    }
  }
  await api.waitForExpression(
    creativeOpenedExpression,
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
  const closed = () =>
    api.evaluate<boolean>(`(() => {
      const modalOpen = [...document.querySelectorAll(
        '[role="dialog"][aria-modal="true"]'
      )].some((el) => el.getClientRects().length > 0);
      const visibleVideos = [...document.querySelectorAll('video')].filter((video) => {
        const rect = video.getBoundingClientRect();
        return rect.width > 20 && rect.height > 20;
      });
      return !modalOpen && visibleVideos.length === 0;
    })()`).catch(() => false);

  if (await closed()) return;
  for (let attempt = 0; attempt < 4; attempt++) {
    await api.evaluate<boolean>(`(() => {
      const dialog = [...document.querySelectorAll(
        '[role="dialog"][aria-modal="true"]'
      )].find((el) => el.getClientRects().length > 0);
      const wrap = dialog?.parentElement;
      if (!wrap) return true;
      for (const [type, buttons] of [
        ['mousedown', 1],
        ['mouseup', 0],
        ['click', 0],
      ]) {
        wrap.dispatchEvent(new MouseEvent(type, {
          bubbles: true,
          cancelable: true,
          view: window,
          button: 0,
          buttons,
        }));
      }
      return true;
    })()`).catch(() => false);
    await sleep(700);
    if (await closed()) return;
    await api.action({ kind: "press", key: "Escape" }).catch(() => undefined);
    await sleep(700);
    if (await closed()) return;
  }
  throw new AppError(
    "BIGSPY_CREATIVE_CLOSE_FAILED",
    "点击 BigSpy 详情弹窗蒙层后仍未关闭",
  );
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
  const quotaExhausted = await applyBigSpyFilters(api, selection.title);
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
    throw new AppError(
      "BIGSPY_INSUFFICIENT_CREATIVES",
      `BigSpy 第一页只找到 ${cards.length}/${videoCount} 个可用视频：${selection.title}`,
    );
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
): Promise<{
  resources: Array<{ selection: DramaSelection; creatives: DownloadedCreative[] }>;
  hasUsableToday: boolean;
}> {
  const publishedKeys = new Set(publishedTitles.map(normalizedTitle));
  const today = currentShanghaiDate();
  const candidates: Array<{
    selection: DramaSelection;
    creatives: DownloadedCreative[];
    cachedAt: string;
    completeness: number;
    globallyPublished: boolean;
  }> = [];
  const seen = new Set<string>();
  let hasUsableToday = false;
  for (const item of cache.items) {
    const title = cleanText(item.selection?.title);
    const promotionText = cleanText(item.selection?.promotionText);
    const cachedAt = cleanText(item.cachedAt);
    const cachedTimestamp = Date.parse(cachedAt);
    const titleKey = normalizedTitle(title);
    if (
      !title ||
      !promotionText ||
      !titleKey ||
      !cachedAt ||
      !Number.isFinite(cachedTimestamp) ||
      shanghaiDateString(new Date(cachedTimestamp)) !== today
    ) {
      continue;
    }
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
    if (creatives.length !== videoCount) continue;
    hasUsableToday = true;
    if (seen.has(titleKey)) continue;
    seen.add(titleKey);
    if (publishedKeys.has(titleKey)) continue;
    candidates.push({
      selection,
      creatives,
      cachedAt,
      completeness: creatives.length / videoCount,
      globallyPublished: false,
    });
  }
  candidates.sort(
    (left, right) =>
      right.completeness - left.completeness ||
      Number(left.globallyPublished) - Number(right.globallyPublished) ||
      right.cachedAt.localeCompare(left.cachedAt),
  );
  return {
    resources: candidates.slice(0, count).map(({ selection, creatives }) => ({
      selection,
      creatives,
    })),
    hasUsableToday,
  };
}

async function saveSourceResourceCache(
  cache: SourceResourceCacheFile,
  resources: Array<{ selection: DramaSelection; creatives: DownloadedCreative[] }>,
  videoCount: number,
): Promise<void> {
  const now = new Date().toISOString();
  const merged = new Map<string, CachedSourceResource>();
  for (const item of cache.items) {
    const title = cleanText(item.selection?.title);
    const key = normalizedTitle(title);
    if (!key || !cleanText(item.selection?.promotionText)) continue;
    const selection: DramaSelection = {
      title,
      promotionText: cleanText(item.selection.promotionText),
      promotionLink: cleanText(item.selection.promotionLink),
      detailUrl: cleanText(item.selection.detailUrl),
    };
    const creatives = await existingCreativesForSelection(
      selection,
      videoCount,
      Array.isArray(item.creatives) ? item.creatives : [],
    );
    if (creatives.length !== videoCount) continue;
    merged.set(key, {
      selection,
      creatives,
      cachedAt: cleanText(item.cachedAt) || now,
    });
  }
  for (const resource of resources) {
    const titleKey = normalizedTitle(resource.selection.title);
    if (!titleKey || !cleanText(resource.selection.promotionText)) continue;
    const creatives = await existingCreativesForSelection(
      resource.selection,
      videoCount,
      resource.creatives,
    );
    if (creatives.length !== videoCount) continue;
    merged.set(titleKey, {
      selection: resource.selection,
      creatives,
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
    const explicitTwoFactorRoute = pathname.includes('two_step_verification');
    const twoFactorPrompt = explicitTwoFactorRoute && [
      '前往你的身份验证应用',
      '身份验证应用',
      '双重验证',
      '两步验证',
      'two-factor authentication',
      'authentication app',
      'enter the code',
      'enter a code',
      'code à 6 chiffres',
      'entrez le code',
      'application d’authentification',
      "application d'authentification",
      'authentification à deux facteurs',
      'code d’authentification',
      "code d'authentification",
    ].some((marker) => text.includes(marker));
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
      "confirm that you're human",
      'confirm that you are human',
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
    const blockingHumanChallengeText = [
      "i'm not a robot",
      'im not a robot',
      'not a robot',
      'complete the security check',
      'enter the characters',
      'unusual activity',
      'je ne suis pas un robot',
      'vérification de sécurité',
      'confirmez que vous êtes une personne',
      '我不是机器人',
      '请确认你是真人',
      '请输入图中的字符',
      '异常活动',
    ].some((marker) => text.includes(marker));
    const readyForTwoFactor =
      challengeFrames.length === 0 &&
      (!!twoFactorInput ||
        (explicitTwoFactorRoute && twoFactorPrompt && !blockingHumanChallengeText));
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

async function findFacebookTwoFactorInputSelector(
  api: PinchTabApi,
): Promise<string | null> {
  return api.evaluate<string | null>(`(() => {
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        Number(style.opacity || 1) > 0.05;
    };
    const metadata = (el) => [
      el.name,
      el.id,
      el.autocomplete,
      el.getAttribute('aria-label'),
      el.getAttribute('placeholder'),
      el.getAttribute('title'),
      el.getAttribute('inputmode'),
    ].filter(Boolean).join(' ').toLocaleLowerCase();
    const pageHasTwoFactorPrompt =
      /two-factor|two-step|authentication app|身份验证应用|双重验证|两步验证/i.test(
        (document.body?.innerText || '').toLocaleLowerCase(),
      );
    const explicitTwoFactorRoute =
      location.pathname.toLocaleLowerCase().includes('two_step_verification');
    const visibleInputs = [...document.querySelectorAll('input')]
      .filter((el) =>
        visible(el) &&
        !el.disabled &&
        !['hidden', 'submit', 'button', 'checkbox', 'radio', 'password'].includes(el.type),
      );
    const candidates = visibleInputs
      .filter((el) => {
        const meta = metadata(el);
        const maxLength = Number(el.getAttribute('maxlength') || 0);
        return el.name === 'approvals_code' ||
          el.autocomplete === 'one-time-code' ||
          /two-factor|two-step|authentication code|one-time code|身份验证应用|双重验证|两步验证/.test(meta) ||
          (['tel', 'text', 'number'].includes(el.type) &&
            pageHasTwoFactorPrompt &&
            ((maxLength === 6 || maxLength === 8) ||
              el.getAttribute('inputmode') === 'numeric'));
      });
    candidates.sort((left, right) => {
      const score = (el) => {
        let value = 0;
        if (el.name === 'approvals_code') value += 100;
        if (el.autocomplete === 'one-time-code') value += 90;
        if (Number(el.getAttribute('maxlength') || 0) === 6) value += 40;
        if (el.type === 'tel') value += 20;
        return value;
      };
      return score(right) - score(left);
    });
    const candidate = candidates[0] ||
      (explicitTwoFactorRoute && visibleInputs.length === 1 ? visibleInputs[0] : null);
    if (!candidate) return null;
    candidate.setAttribute('data-codex-facebook-2fa', '1');
    return '[data-codex-facebook-2fa="1"]';
  })()`);
}

async function waitForFacebookHumanVerification(
  api: PinchTabApi,
  label: string,
): Promise<boolean> {
  let state = await inspectFacebookHumanVerification(api);
  if (!state.inChallenge) return false;

  log(
    `${label}检测到 Facebook 人工校验（${state.kind}）。请在 ${FACEBOOK_HUMAN_VERIFICATION_TIMEOUT_SECONDS} 秒内于当前有头浏览器完成验证。`,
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
        `${label}人工校验超过 ${FACEBOOK_HUMAN_VERIFICATION_TIMEOUT_SECONDS} 秒未完成，已停止当前账号`,
        { kind: state.kind, url: state.url },
      );
    }
    if (now - lastReminderAt >= FACEBOOK_HUMAN_VERIFICATION_LOG_INTERVAL_MS) {
      const elapsedSeconds = Math.floor((now - startedAt) / 1000);
      log(
        `仍在等待 Facebook 人工校验（${state.kind}），已等待 ${elapsedSeconds} 秒，超过 ${FACEBOOK_HUMAN_VERIFICATION_TIMEOUT_SECONDS} 秒将关闭当前 profile。`,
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
        await advanceFacebookLoginEntrySteps(api, `${label}后的人工校验进入步骤`);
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
        `${label}超过 ${FACEBOOK_HUMAN_VERIFICATION_TIMEOUT_SECONDS} 秒未完成，已停止当前账号`,
      );
    }
    if (now - lastReminderAt >= FACEBOOK_HUMAN_VERIFICATION_LOG_INTERVAL_MS) {
      const elapsedSeconds = Math.floor((now - startedAt) / 1000);
      log(
        `仍在等待人工完成 Facebook 验证，已等待 ${elapsedSeconds} 秒，超过 ${FACEBOOK_HUMAN_VERIFICATION_TIMEOUT_SECONDS} 秒将关闭当前 profile。`,
      );
      lastReminderAt = now;
    }
    await sleep(FACEBOOK_HUMAN_VERIFICATION_POLL_MS);
  }
}

async function submitFacebookTwoFactorCode(api: PinchTabApi): Promise<boolean> {
  const marked = await api.evaluate<boolean>(`(() => {
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' &&
        style.visibility !== 'hidden' &&
        el.getAttribute('aria-hidden') !== 'true' &&
        !el.disabled;
    };
    const input = document.querySelector('[data-codex-facebook-2fa="1"]');
    if (!input) return false;
    const submit = [...document.querySelectorAll('[role="button"], button')]
      .filter(visible)
      .find((button) =>
        button.getAttribute('role') === 'button' &&
        !button.getAttribute('aria-label') &&
        !!(input.compareDocumentPosition(button) & Node.DOCUMENT_POSITION_FOLLOWING) &&
        button.getAttribute('aria-disabled') !== 'true'
      );
    if (!submit) return false;
    submit.setAttribute('data-codex-facebook-2fa-submit', '1');
    return true;
  })()`);
  if (!marked) return false;
  const clickRequest = api
    .action({
      kind: "click",
      selector: '[data-codex-facebook-2fa-submit="1"]',
    })
    .catch(() => undefined);
  void clickRequest;
  return true;
}

async function fillFacebookTwoFactorCode(
  api: PinchTabApi,
  selector: string,
  code: string,
): Promise<void> {
  await api.evaluate<boolean>(`(() => {
    const input = document.querySelector(${JSON.stringify(selector)});
    if (!(input instanceof HTMLInputElement)) return false;
    input.focus();
    input.select();
    return true;
  })()`);
  await api.action({ kind: "type", selector, text: code });
  const written = await api.waitForExpression(
    `document.querySelector(${JSON.stringify(selector)})?.value === ${JSON.stringify(code)}`,
    5_000,
    "Facebook 2FA 验证码稳定写入",
  ).then(() => true).catch(() => false);
  if (written) return;
  await api.focusControl(selector);
  await api.action({ kind: "press", key: "ctrl+a" }).catch(() => undefined);
  await api.insertTextViaCdp(code);
  await api.waitForExpression(
    `document.querySelector(${JSON.stringify(selector)})?.value === ${JSON.stringify(code)}`,
    5_000,
    "Facebook 2FA 验证码写入",
  );
}

async function advanceFacebookLoginEntrySteps(
  api: PinchTabApi,
  label: string,
): Promise<void> {
  let advancedCount = 0;
  for (let step = 0; step < 12; step++) {
    const state = await inspectFacebookHumanVerification(api);
    if (state.inChallenge) {
      await waitForFacebookHumanVerification(api, label);
      continue;
    }
    if (state.readyForTwoFactor) return;

    const pageState = await api.evaluate<{
      signedIn: boolean;
      hasPassword: boolean;
      hasDialog: boolean;
      pathname: string;
    }>(`(() => {
      const visible = (el) => {
        const style = getComputedStyle(el);
        return el.getClientRects().length > 0 &&
          style.display !== 'none' &&
          style.visibility !== 'hidden';
      };
      const signedIn = [...document.querySelectorAll(
        '[role="button"][aria-haspopup="dialog"], button[aria-haspopup="dialog"]'
      )].some((el) => visible(el) && !!el.querySelector('img, [role="img"]'));
      const hasDialog = [...document.querySelectorAll(
        '[role="dialog"], [aria-modal="true"]'
      )].some(visible);
      return {
        signedIn,
        hasPassword: !!document.querySelector('input[name="pass"]'),
        hasDialog,
        pathname: location.pathname,
      };
    })()`);
    if (pageState.signedIn && !pageState.hasPassword) return;
    if (pageState.hasPassword) return;

    const entryRoute = /login|checkpoint|two_step_verification|privacy\/consent/i.test(
      pageState.pathname,
    );
    if (!entryRoute && !pageState.hasDialog) return;

    const before = await api.bodyText().catch(() => "");
    const advanced = await clickFacebookStructuralAction(api, "primary");
    if (!advanced) return;
    if (advancedCount++ === 0) {
      log(`${label}：开始自动处理进入流程`);
    }
    await sleep(1200);
    await api.waitForNetworkIdle(8_000).catch(() => undefined);
    const after = await api.bodyText().catch(() => "");
    if (after && after === before && !pageState.hasDialog) return;
  }
}

async function clickFacebookLoginContinueIfPresent(api: PinchTabApi): Promise<boolean> {
  const before = await api.evaluate<string>(`(() => {
    const text = (document.body?.innerText || '').replace(/\\s+/g, ' ').trim();
    return location.href + '|' + text.slice(0, 600);
  })()`);
  const clicked = await api.evaluate<boolean>(`(() => {
    const visible = (el) => {
      const style = getComputedStyle(el);
      return el.getClientRects().length > 0 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        Number(style.opacity || 1) > 0.05 &&
        !el.disabled && el.getAttribute('aria-disabled') !== 'true';
    };
    if (document.querySelector('input[name="pass"]')) return false;
    const email = document.querySelector('input[name="email"]');
    if (email) {
      const submit = email.closest('form')?.querySelector(
        'button[type="submit"], input[type="submit"], button[name="login"]'
      );
      if (!submit || !visible(submit)) return false;
      submit.click();
      return true;
    }
    const scope =
      [...document.querySelectorAll('[role="dialog"], [aria-modal="true"]')]
        .filter(visible)
        .at(-1) || document.querySelector('[role="main"]') || document;
    const controls = [...scope.querySelectorAll(
      'button, [role="button"], input[type="submit"], input[type="button"]'
    )].filter(visible);
    const target = controls.at(-1);
    if (!target) return false;
    target.click();
    return true;
  })()`).catch(() => false);
  if (!clicked) return false;
  log("Facebook 登录页无需输入账号密码，点击继续");
  const changed = await api.waitForExpression(
    `(() => {
      const text = (document.body?.innerText || '').replace(/\\s+/g, ' ').trim();
      const signedIn = [...document.querySelectorAll(
        '[role="button"][aria-haspopup="dialog"], button[aria-haspopup="dialog"]'
      )].some((el) => {
        const style = getComputedStyle(el);
        return style.display !== 'none' && style.visibility !== 'hidden' &&
          !!el.querySelector('img, [role="img"]');
      });
      return signedIn ||
        !!document.querySelector('input[name="pass"]') ||
        location.pathname.includes('two_step_verification') ||
        location.pathname.includes('/checkpoint') ||
        location.href + '|' + text.slice(0, 600) !== ${JSON.stringify(before)};
    })()`,
    15_000,
    "Facebook 登录继续按钮",
  ).then(() => true).catch(() => false);
  if (changed) return true;
  return false;
}

async function submitFacebookPasswordLogin(api: PinchTabApi): Promise<boolean> {
  const result = await api.evaluate<{
    clicked: boolean;
    formId: string | null;
    targetText: string;
  }>(`(() => {
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 2 && rect.height > 2 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        !el.disabled && el.getAttribute('aria-disabled') !== 'true';
    };
    const password = document.querySelector('input[name="pass"]');
    const form = password?.closest('form');
    if (!form) return { clicked: false, formId: null, targetText: '' };
    const controls = [...form.querySelectorAll(
      'button, [role="button"], input[type="submit"]'
    )].filter(visible);
    const submit =
      controls.find((el) =>
        el.matches('button[type="submit"], input[type="submit"], button[name="login"]')
      ) ||
      controls.at(-1);
    if (!submit) return { clicked: false, formId: form.id || null, targetText: '' };
    const targetText = (submit.innerText || submit.value || '')
      .replace(/\\s+/g, ' ')
      .trim();
    submit.click();
    return { clicked: true, formId: form.id || null, targetText };
  })()`);
  if (!result.clicked) return false;
  debug(
    `Facebook 密码登录按钮已通过 DOM 点击${result.targetText ? `：${result.targetText}` : ""}`,
  );
  return true;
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
      [...document.querySelectorAll(
        'button, [role="button"], a[role="button"], a[tabindex="0"], input[type="submit"], input[type="button"]'
      )].some((el) => {
        const style = getComputedStyle(el);
        return el.getClientRects().length > 0 &&
          style.display !== 'none' && style.visibility !== 'hidden' &&
          /^(continue|continuer|weiter|continuar|продолжить|继续)$/i.test(
            (el.innerText || el.value || el.getAttribute('aria-label') || '')
              .replace(/\\s+/g, ' ').trim()
          );
      }) ||
      [...document.querySelectorAll(
        '[role="button"][aria-haspopup="dialog"], button[aria-haspopup="dialog"]'
      )].some((el) => {
        const style = getComputedStyle(el);
        return style.display !== 'none' && style.visibility !== 'hidden' &&
          !!el.querySelector('img, [role="img"]');
      })
    )`,
    60000,
    "Facebook 首页登录状态",
  );

  const loginState = await api.evaluate<{
    needsLogin: boolean;
    signedIn: boolean;
    hasContinue: boolean;
  }>(`(() => {
    const hasAccountMenu = [...document.querySelectorAll(
      '[role="button"][aria-haspopup="dialog"], button[aria-haspopup="dialog"]'
    )].some((el) => {
      const style = getComputedStyle(el);
      return style.display !== 'none' && style.visibility !== 'hidden' &&
        !!el.querySelector('img, [role="img"]');
    });
    const hasContinue = [...document.querySelectorAll(
      'button, [role="button"], a[role="button"], a[tabindex="0"], input[type="submit"], input[type="button"]'
    )].some((el) => {
      const style = getComputedStyle(el);
      return el.getClientRects().length > 0 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        /^(continue|continuer|weiter|continuar|продолжить|继续)$/i.test(
          (el.innerText || el.value || el.getAttribute('aria-label') || '')
            .replace(/\\s+/g, ' ').trim()
        );
    });
    return {
    needsLogin: (!!document.querySelector('input[name="email"]') || hasContinue) &&
      !hasAccountMenu,
    signedIn: !location.pathname.includes('/login') &&
      !location.pathname.includes('two_step_verification') &&
      !location.pathname.includes('/checkpoint') &&
      hasAccountMenu,
    hasContinue
    };
  })()`);
  if (!loginState.hasContinue && loginState.signedIn && !loginState.needsLogin) {
    log("账号登录成功");
    return;
  }
  if (!loginState.hasContinue && !loginState.needsLogin) {
    throw new AppError(
      "FACEBOOK_LOGIN_STATE_UNKNOWN",
      "无法确认 Facebook 登录状态：页面既没有登录表单，也没有登录后的导航栏",
    );
  }

  if (loginState.hasContinue) {
    const continued = await clickFacebookLoginContinueIfPresent(api);
    if (continued) {
      const afterContinue = await api.evaluate<{
        signedIn: boolean;
        hasPassword: boolean;
        twoFactor: boolean;
      }>(`(() => {
        const hasAccountMenu = [...document.querySelectorAll(
          '[role="button"][aria-haspopup="dialog"], button[aria-haspopup="dialog"]'
        )].some((el) => {
          const style = getComputedStyle(el);
          return style.display !== 'none' && style.visibility !== 'hidden' &&
            !!el.querySelector('img, [role="img"]');
        });
        return {
          signedIn: hasAccountMenu &&
            !location.pathname.includes('/login') &&
            !location.pathname.includes('two_step_verification') &&
            !location.pathname.includes('/checkpoint'),
          hasPassword: !!document.querySelector('input[name="pass"]'),
          twoFactor: location.pathname.includes('two_step_verification'),
        };
      })()`);
      if (afterContinue.signedIn) {
        await handleFacebookPostLoginInterstitials(api, options);
        await waitForFacebookLoginCondition(
          api,
          `!location.pathname.includes('two_step_verification') &&
           !location.pathname.includes('/login') &&
           !location.pathname.includes('/checkpoint')`,
          FACEBOOK_AUTH_TIMEOUT_MS,
          "Facebook 登录完成",
        );
        log("账号登录成功");
        return;
      }
      if (afterContinue.hasPassword) {
        log("Facebook 继续后进入账号密码登录步骤");
      }
    }
  }

  const passwordFieldReady = await api.evaluate<boolean>(
    `!!document.querySelector('input[name="pass"]')`,
  );
  if (!passwordFieldReady) {
    await api.navigate("https://www.facebook.com/login");
    await api.waitForExpression(
      `document.readyState === 'complete' &&
       !!document.querySelector('input[name="pass"]')`,
      FACEBOOK_AUTH_TIMEOUT_MS,
      "Facebook 标准登录表单",
    );
  }
  log("账号未登录，开始登录");
  await api.waitForExpression(
    `!!document.querySelector('input[name="pass"]')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook 登录凭据输入框",
  );
  const credentialFields = await api.evaluate<{
    hasEmail: boolean;
    hasPassword: boolean;
  }>(`(() => ({
    hasEmail: !!document.querySelector('input[name="email"]'),
    hasPassword: !!document.querySelector('input[name="pass"]'),
  }))()`);
  if (credentialFields.hasEmail) {
    await api.fillVerified('input[name="email"]', account.username, "Facebook 邮箱");
    await jitter(options, 0.4);
  } else {
    debug("Facebook 继续页已绑定目标账号，跳过邮箱输入");
  }
  await api.fillVerified('input[name="pass"]', account.password, "Facebook 密码");
  await jitter(options, 0.5);
  await api.waitForExpression(
    `!!document.querySelector('input[name="pass"]')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook 登录表单",
  );
  if (!(await submitFacebookPasswordLogin(api))) {
    await api.focusControl('input[name="pass"]');
    await api.action({ kind: "press", key: "Enter" });
  }
  await sleep(1_000);
  await waitForFacebookHumanVerification(api, "Facebook 登录提交");
  await advanceFacebookLoginEntrySteps(api, "Facebook 登录提交后的进入步骤");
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
    const hasCaptchaFrame = await api.evaluate<boolean>(
      `!!document.querySelector('iframe#captcha-recaptcha')`,
    );
    if (hasCaptchaFrame) {
      log("检测到 Facebook 图片验证，等待人工完成");
      await waitForFacebookHumanVerification(api, "Facebook 图片验证");
    }
    const suppliedCode = cleanText(account["2fa"] || "");
    let code = "";
    let totpSecret = "";
    if (/^\d{6}$/.test(suppliedCode)) {
      code = suppliedCode;
    } else {
      const secret = cleanText(
        account.twoFactorSecret || account.otpSecret || account["2fa"] || "",
      );
      totpSecret = secret;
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
      await advanceFacebookLoginEntrySteps(api, "Facebook 人工验证后的进入步骤");
      await handleFacebookPostLoginInterstitials(api, options);
      log("账号登录成功");
      return;
    }

    let codeSelector: string | null = null;
    const codeInputDeadline = Date.now() + 30_000;
    while (Date.now() < codeInputDeadline && !codeSelector) {
      codeSelector = await findFacebookTwoFactorInputSelector(api).catch(() => null);
      if (!codeSelector) await sleep(300);
    }
    if (!codeSelector) {
      throw new AppError(
        "FACEBOOK_2FA_INPUT_NOT_FOUND",
        "Facebook 2FA 页面出现后 30 秒内未找到可见验证码输入框",
        await api.url().catch(() => ""),
      );
    }
    log("已检测到 Facebook 2FA 验证码输入框");
    if (totpSecret) {
      // TOTP 每 30 秒变化，输入框延迟出现时在真正填写前刷新一次。
      code = await generateLocalTotp(totpSecret);
    }
    await fillFacebookTwoFactorCode(api, codeSelector, code);
    log("Facebook 2FA 验证码已填入");
    await api.waitForExpression(
      `(() => {
        const visible = (el) => {
          const rect = el.getBoundingClientRect();
          const style = getComputedStyle(el);
          return rect.width > 1 && rect.height > 1 &&
            style.display !== 'none' && style.visibility !== 'hidden' &&
            el.getAttribute('aria-hidden') !== 'true';
        };
        const input = document.querySelector('[data-codex-facebook-2fa="1"]');
        if (!input) return false;
        const buttons = [...document.querySelectorAll('[role="button"]')]
          .filter(visible);
        return buttons.some((button) =>
          !button.getAttribute('aria-label') &&
          !!(input.compareDocumentPosition(button) & Node.DOCUMENT_POSITION_FOLLOWING) &&
          button.getAttribute('aria-disabled') !== 'true'
        );
      })()`,
      5_000,
      "Facebook 2FA Continue 可点击",
    );
    await jitter(options, 0.5);
    if (!(await submitFacebookTwoFactorCode(api))) {
      await clickFacebookStructuralAction(api, "primary");
    }
    await advanceFacebookLoginEntrySteps(api, "Facebook 2FA 提交后的进入步骤");
    await waitForFacebookLoginCondition(
      api,
      `!location.pathname.includes('two_step_verification')`,
      FACEBOOK_AUTH_TIMEOUT_MS,
      "Facebook 2FA 提交",
    );
    await advanceFacebookLoginEntrySteps(api, "Facebook 2FA 后的进入步骤");
  }

  await advanceFacebookLoginEntrySteps(api, "Facebook 登录进入主页");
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
      await clickFacebookStructuralAction(api, "first");
      await sleep(1500);
      continue;
    }

    if (url.includes("/privacy/consent")) {
      if (/Démarrer|Get started/i.test(text)) {
        log("打开 Facebook 隐私选择");
        await clickFacebookStructuralAction(api, "primary");
        await sleep(1200);
        continue;
      }

      if (
        /Utiliser sans paiement avec des publicités|Use without paying with ads/i.test(text) &&
        /Continuer|Continue/i.test(text)
      ) {
        log("选择无订阅的广告支持模式");
        await clickFacebookStructuralAction(api, "option-last");
        await sleep(500);
        await clickFacebookStructuralAction(api, "primary");
        await sleep(1500);
        continue;
      }

      if (/Accepter|Accept/i.test(text) && /données|data/i.test(text)) {
        log("确认 Facebook 广告支持模式");
        await clickFacebookStructuralAction(api, "primary");
        await sleep(1500);
        continue;
      }

      if (/expérience publicitaire|ad experience/i.test(text) && /\bOK\b/i.test(text)) {
        log("完成 Facebook 广告偏好提示");
        await clickFacebookStructuralAction(api, "primary");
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
    const root = document.querySelector('[role="main"]') || document.body;
    for (const anchor of root.querySelectorAll('a[href]')) {
      if (!isPageHref(anchor.href)) continue;
      const innerName = clean(anchor.innerText);
      const ariaName = clean(anchor.getAttribute('aria-label'));
      if (!innerName && anchor.querySelector('img, [role="img"]')) continue;
      const name = innerName || ariaName;
      if (!name || name.length > 120) continue;
      const absolute = anchor.href.split('#')[0];
      const id = absolute.match(/[?&]id=(\\d+)/)?.[1] || absolute;
      const nameKey = name.toLocaleLowerCase();
      const current = out.get(id);
      if (current) continue;
      if (!current && [...out.values()].some((page) => page.name.toLocaleLowerCase() === nameKey)) {
        continue;
      }
      out.set(id, { id: String(id), name, url: absolute });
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
      const innerName = clean(anchor.innerText);
      const ariaName = clean(anchor.getAttribute('aria-label'));
      if (!innerName && anchor.querySelector('img, [role="img"]')) continue;
      const name = innerName || ariaName;
      if (!name || name.length > 120) continue;
      const absolute = anchor.href.split('#')[0];
      const id = absolute.match(/[?&]id=(\\d+)/)?.[1] || absolute;
      const current = out.get(id);
      if (current) continue;
      out.set(id, { id: String(id), name, url: absolute });
    }
    return [...out.values()];
  })()`);
}

async function findFacebookAccountMenuButtonSelector(
  api: PinchTabApi,
): Promise<string | null> {
  return api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        Number(style.opacity || 1) > 0.05;
    };
    const candidates = [...document.querySelectorAll(
      '[role="button"][aria-haspopup="dialog"], button[aria-haspopup="dialog"]'
    )].filter((el) => {
      if (!visible(el)) return false;
      return !!el.querySelector('img, svg, [role="img"]');
    });
    return candidates.length ? cssPath(candidates[0]) : null;
  })()`);
}

async function ensureFacebookYourPagesOpen(
  api: PinchTabApi,
  options: CliOptions,
  settings: { allowEmpty?: boolean } = {},
): Promise<void> {
  const inspectPageList = () =>
    api.evaluate<{
      hasCreatePage: boolean;
      hasPageLink: boolean;
      loading: boolean;
    }>(`(() => {
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      };
      const controls = [...document.querySelectorAll('a, button, [role="button"]')];
      const hasCreatePage = controls.some((el) => {
        if (!visible(el)) return false;
        return /^Create Page$/i.test(
          (el.innerText || el.getAttribute('aria-label') || '')
            .replace(/\s+/g, ' ').trim()
        );
      });
      const main = document.querySelector('[role="main"]') || document.body;
      const hasPageLink = [...main.querySelectorAll('a[href]')].some((el) => {
        const href = el.href || '';
        return /\\/profile\\.php\\?id=\\d+/i.test(href) ||
          /\\/pages\\/(?!create\\/?$|creation\\/?$)[^/]+\\/?$/i.test(new URL(href, location.href).pathname);
      });
      const loading = [
        ...document.querySelectorAll(
          '[aria-busy="true"], [role="progressbar"]',
        ),
      ].some(visible);
      return { hasCreatePage, hasPageLink, loading };
    })()`).catch(() => ({
      hasCreatePage: false,
      hasPageLink: false,
      loading: false,
    }));

  let pageListState = await inspectPageList();
  if (pageListState.hasCreatePage || pageListState.hasPageLink) {
    if (settings.allowEmpty || pageListState.hasCreatePage) return;
  }
  await api.waitForNetworkIdle(5_000).catch(() => undefined);
  pageListState = await inspectPageList();
  if (!pageListState.hasCreatePage && !pageListState.hasPageLink) {
    warn("Pages 页面未加载完成，重新打开 your_pages 分类地址");
    await api.navigate(FACEBOOK_PAGES_URL);
  }
  if (settings.allowEmpty) {
    const startedAt = Date.now();
    let emptySince: number | undefined;
    while (Date.now() - startedAt < 20_000) {
      pageListState = await inspectPageList();
      if (pageListState.hasPageLink) return;
      if (pageListState.hasCreatePage && !pageListState.loading) {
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
    `(() => {
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      };
      const controls = [...document.querySelectorAll('[role="button"], button, a')];
      const hasCreatePage = controls.some((el) => {
        if (!visible(el)) return false;
        return /^Create Page$/i.test(
          (el.innerText || el.getAttribute('aria-label') || '')
            .replace(/\s+/g, ' ').trim()
        );
      });
      const main = document.querySelector('[role="main"]') || document.body;
      const hasPageLink = [...main.querySelectorAll('a[href]')].some((el) =>
        /\\/profile\\.php\\?id=\\d+/i.test(el.href) ||
        /\\/pages\\/(?!create\\/?$|creation\\/?$)[^/]+\\/?$/i.test(
          new URL(el.href, location.href).pathname,
        )
      );
      const loading = [...document.querySelectorAll(
        '[aria-busy="true"], [role="progressbar"]'
      )].some(visible);
      return document.readyState === 'complete' &&
        (hasCreatePage || hasPageLink || (!!main && !loading));
    })()`,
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
  await waitForFacebookLoginCondition(
    api,
    `document.readyState === 'complete' && (() => {
      return [...document.querySelectorAll(
        '[role="button"][aria-haspopup="dialog"], button[aria-haspopup="dialog"]'
      )].some((el) => {
        const style = getComputedStyle(el);
        return style.display !== 'none' && style.visibility !== 'hidden' &&
          !!el.querySelector('img, [role="img"]');
      });
    })()`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook 头像菜单",
  );
  const accountSelector = await findFacebookAccountMenuButtonSelector(api);
  if (!accountSelector) {
    throw new AppError("FACEBOOK_ACCOUNT_MENU_NOT_FOUND", "Facebook 找不到头像菜单");
  }

  const menuVisibleExpression = `(() => {
    const visible = (el) => {
      const style = getComputedStyle(el);
      return el.getClientRects().length > 0 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        Number(style.opacity || 1) > 0.05;
    };
    const account = document.querySelector(${JSON.stringify(accountSelector)});
    if (account?.getAttribute('aria-expanded') === 'true') return true;
    return [...document.querySelectorAll('[role="dialog"], [role="menu"]')].some((menu) => {
      if (!visible(menu)) return false;
      return [...menu.querySelectorAll('button, [role="button"]')].some(visible);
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
      const el = document.querySelector(${JSON.stringify(accountSelector)});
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
  const directSwitchSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const wanted = clean(${JSON.stringify(targetName)}).toLocaleLowerCase();
    const dialogs = [...document.querySelectorAll('[role="dialog"], [role="menu"]')]
      .filter(visible);
    const button = dialogs.flatMap((dialog) =>
      [...dialog.querySelectorAll('button, [role="button"]')]
    ).find((el) => {
      if (!visible(el)) return false;
      const name = clean(el.innerText || el.getAttribute('aria-label')).toLocaleLowerCase();
      return name.includes(wanted);
    });
    return button ? cssPath(button) : null;
  })()`);
  if (directSwitchSelector) {
    debug(`头像菜单直接切换到目标身份：${targetName}`);
    await api.action({ kind: "click", selector: directSwitchSelector, mode: "dom" });
    return;
  }

  const seeAllSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const dialogs = [...document.querySelectorAll('[role="dialog"], [role="menu"]')]
      .filter(visible);
    const buttons = dialogs.flatMap((dialog) =>
      [...dialog.querySelectorAll('button, [role="button"]')].filter(visible)
    );
    const button = buttons.find((el) =>
      /See all profiles|Voir tous les profils|查看所有个人主页/i.test(
        el.innerText || el.getAttribute('aria-label') || ''
      )
    );
    return button ? cssPath(button) : null;
  })()`);
  if (!seeAllSelector) {
    throw new AppError(
      "FACEBOOK_SEE_ALL_PROFILES_NOT_FOUND",
      "Facebook 头像菜单找不到 See all profiles",
    );
  }
  await api.action({ kind: "click", selector: seeAllSelector, mode: "dom" });
  await waitForFacebookLoginCondition(
    api,
    `(() => {
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      };
      const wanted = ${JSON.stringify(normalizedTitle(targetName))};
      return [...document.querySelectorAll('[role="dialog"], [role="menu"]')]
        .filter(visible)
        .some((dialog) => {
          const buttons = [...dialog.querySelectorAll('button, [role="button"]')]
            .filter(visible);
          return buttons.length >= 3 && buttons.some((button) =>
            (button.innerText || button.getAttribute('aria-label') || '')
              .normalize('NFKC')
              .toLocaleLowerCase()
              .replace(/\\s+/g, ' ')
              .includes(wanted)
          );
        });
    })()`,
    30_000,
    "Facebook Select profile 面板",
  );

  const target = await api.evaluate<{
    selector: string;
    currentlySelected: boolean;
  } | null>(`(() => {
    ${cssPathFunction()}
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
    const wanted = clean(${JSON.stringify(targetName)}).toLocaleLowerCase();
    const dialogs = [...document.querySelectorAll('[role="dialog"], [role="menu"]')].filter(visible);
    const dialog = dialogs
      .filter((item) =>
        [...item.querySelectorAll('button, [role="button"]')].some((button) =>
          visible(button) &&
          clean(button.getAttribute('aria-label') || button.innerText)
            .toLocaleLowerCase()
            .includes(wanted)
        )
      )
      .at(-1);
    if (!dialog) return null;
    const row = [...dialog.querySelectorAll('button, [role="button"]')].find((el) => {
      if (!visible(el)) return false;
      const text = clean(el.getAttribute('aria-label') || el.innerText).toLocaleLowerCase();
      return text === wanted || text.startsWith(wanted + ',') || text.startsWith(wanted + ' ');
    });
    if (!row) return null;
    return {
      selector: cssPath(row),
      currentlySelected:
        row.getAttribute('aria-checked') === 'true' ||
        row.getAttribute('aria-selected') === 'true' ||
        (!!row.getAttribute('aria-current') &&
          row.getAttribute('aria-current') !== 'false'),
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
  await api.action({ kind: "click", selector: target.selector, mode: "dom" });
  await sleep(900);

  const confirmSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
    const dialogs = [...document.querySelectorAll('[role="dialog"], [role="menu"]')].filter(visible);
    const dialog = dialogs[dialogs.length - 1];
    if (!dialog) return null;
    const wanted = clean(${JSON.stringify(targetName)}).toLocaleLowerCase();
    const candidates = [...dialog.querySelectorAll('button, [role="button"]')].filter(
      (el) => visible(el) &&
        !clean(el.innerText || el.getAttribute('aria-label')).toLocaleLowerCase().includes(wanted) &&
        !el.disabled && el.getAttribute('aria-disabled') !== 'true',
    );
    const button = candidates.find((el) =>
      /^(Switch|Changer|切换)$/i.test(clean(el.innerText || el.getAttribute('aria-label')))
    );
    return button ? cssPath(button) : null;
  })()`);
  if (confirmSelector) {
    debug(`点击 Select profile 左下角 Switch 确认：${targetName}`);
    await api.action({ kind: "click", selector: confirmSelector, mode: "dom" });
  }
  await api.waitForExpression(
    `!(() => {
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      };
      const wanted = ${JSON.stringify(normalizedTitle(targetName))};
      return [...document.querySelectorAll('[role="dialog"], [role="menu"]')]
        .filter(visible)
        .some((dialog) => {
          const buttons = [...dialog.querySelectorAll('button, [role="button"]')].filter(visible);
          return buttons.length >= 3 && buttons.some((button) =>
            (button.innerText || button.getAttribute('aria-label') || '')
              .normalize('NFKC')
              .toLocaleLowerCase()
              .replace(/\\s+/g, ' ')
              .includes(wanted)
          );
        });
    })()`,
    30_000,
    `Facebook 确认切换身份：${targetName}`,
  );
}

async function switchFacebookToPersonalProfile(
  api: PinchTabApi,
  knownPageNames: Set<string>,
): Promise<void> {
  let personalName = "";
  for (let attempt = 1; attempt <= 3; attempt++) {
    await openFacebookProfileMenu(api);
    const switchNodes = await api.evaluate<Array<{ name: string }>>(`(() => {
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      };
      const buttons = [...document.querySelectorAll('[role="dialog"], [role="menu"]')]
        .filter(visible)
        .flatMap((menu) => [...menu.querySelectorAll('button, [role="button"]')])
        .filter((button) =>
          visible(button) &&
          !!button.querySelector('img, [role="img"], [style*="background-image"]')
        );
      return buttons
        .map((button) => (button.innerText || button.getAttribute('aria-label') || '')
          .replace(/\\s+/g, ' ')
          .trim())
        .filter(Boolean)
        .map((name) => ({ name }));
    })()`);
    const personalSwitch = switchNodes.find((node) => {
      const profileName = normalizedTitle(
        cleanText(node.name),
      );
      return ![...knownPageNames].some((pageName) => profileName.includes(pageName));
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

    personalName = cleanText(personalSwitch.name);
    debug(`切换到个人账号以创建 Page：${personalSwitch.name}（${attempt}/3）`);
    await selectFacebookProfileInSwitcher(api, personalName);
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
    const switches = await api.evaluate<string[]>(`(() => {
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      };
      return [...document.querySelectorAll('[role="dialog"], [role="menu"]')]
        .filter(visible)
        .flatMap((menu) => [...menu.querySelectorAll('button, [role="button"]')])
        .filter((button) =>
          visible(button) &&
          !!button.querySelector('img, [role="img"], [style*="background-image"]')
        )
        .map((button) => (button.innerText || button.getAttribute('aria-label') || '')
          .replace(/\\s+/g, ' ')
          .trim())
        .filter(Boolean);
    })()`);
    const targetStillOffered = switches.some(
      (name) => normalizedTitle(name).includes(normalizedTitle(targetName)),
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
  const promptState = await api.evaluate<{
    selector: string;
    dialogSelector: string;
  } | null>(`(() => {
    ${cssPathFunction()}
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const dialog = [...document.querySelectorAll(
      '[role="dialog"], [role="alertdialog"], [aria-modal="true"]'
    )].filter((item) => {
      if (!visible(item)) return false;
      return /Use Page|Utiliser la Page|使用主页/i.test(item.innerText || '');
    }).at(-1);
    if (!dialog) return null;
    const controls = [...dialog.querySelectorAll(
      '[role="button"], button, a[role="link"], a[tabindex="0"]'
    )].filter((control) => {
      return visible(control) &&
        !control.disabled &&
        control.getAttribute('aria-disabled') !== 'true';
    });
    controls.sort((left, right) => {
      const a = left.getBoundingClientRect();
      const b = right.getBoundingClientRect();
      return b.width * b.height - a.width * a.height ||
        b.bottom - a.bottom;
    });
    return controls[0]
      ? { selector: cssPath(controls[0]), dialogSelector: cssPath(dialog) }
      : null;
  })()`);
  if (promptState) {
    debug(`处理主页身份结构弹窗：${expectedPageName || "当前主页"}`);
    await api.action({ kind: "click", selector: promptState.selector }).catch(async () => {
      await api.action({ kind: "click", selector: promptState.selector, mode: "dom" });
    });
    await api.waitForExpression(
      `!(() => {
        const dialog = document.querySelector(${JSON.stringify(promptState.dialogSelector)});
        if (!dialog) return false;
        const rect = dialog.getBoundingClientRect();
        const style = getComputedStyle(dialog);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      })()`,
      15_000,
      `Facebook 主页身份提示关闭（${expectedPageName || "当前主页"}）`,
    ).catch(() => undefined);
    return true;
  }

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
      const enteredPage = await api.waitForExpression(
        `!(() => {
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
        })()`,
        3_000,
        `切换到主页 ${expectedPageName || "Page"}`,
      ).then(() => true).catch(() => false);
      if (enteredPage) {
        debug(`已通过 Switch 进入主页：${expectedPageName || "Page"}`);
        return true;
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
    const enteredPage = await api.waitForExpression(
      `!(() => {
        const visible = (el) => {
          const rect = el.getBoundingClientRect();
          const style = getComputedStyle(el);
          return rect.width > 1 && rect.height > 1 &&
            style.display !== 'none' && style.visibility !== 'hidden';
        };
        return [...document.querySelectorAll('button, [role="button"]')].some(
          (el) => visible(el) &&
            /^(Use Page|Utiliser la Page|使用主页)$/i.test(
              (el.innerText || el.getAttribute('aria-label') || '').replace(/\\s+/g, ' ').trim(),
            ),
        );
      })()`,
      3_000,
      `Facebook Use Page 切换（${expectedPageName || "当前主页"}）`,
    ).then(() => true).catch(() => false);
    if (enteredPage) {
      debug("Facebook Use Page 已确认");
      return true;
    }
  }
  throw new AppError(
    "FACEBOOK_USE_PAGE_FAILED",
    "Facebook 出现 Use Page 弹窗，但连续三次点击仍未切换到主页身份",
  );
}

async function openFacebookCreatePageFromProfileMenu(
  api: PinchTabApi,
  options: CliOptions,
  knownPageNames: Set<string>,
): Promise<void> {
  await switchFacebookToPersonalProfile(api, knownPageNames);

  await api.navigate(FACEBOOK_PAGES_URL);
  await api.waitForExpression(
    `(() => {
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      };
      return [...document.querySelectorAll('[role="button"], button')].some((el) => {
        if (!visible(el)) return false;
        return /^Create Page$/i.test(
          (el.innerText || el.getAttribute('aria-label') || '')
            .replace(/\s+/g, ' ').trim()
        );
      });
    })()`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook 个人账号 Pages 页面",
  );
  const createPageSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const button = [...document.querySelectorAll('[role="button"], button')]
      .find((el) => {
        if (!visible(el)) return false;
        return /^Create Page$/i.test(
          (el.innerText || el.getAttribute('aria-label') || '')
            .replace(/\s+/g, ' ').trim()
        );
      });
    return button ? cssPath(button) : null;
  })()`);
  if (!createPageSelector) {
    throw new AppError("FACEBOOK_CREATE_PAGE_MENU_NOT_FOUND", "Pages 左侧找不到 Create Page");
  }
  debug("Facebook 左侧 Create Page 入口已定位");
  await api.action({ kind: "press", key: "Escape" }).catch(() => undefined);
  await sleep(400);
  try {
    await api.action({ kind: "click", selector: createPageSelector, mode: "dom" });
  } catch (error) {
    await api.action({ kind: "click", selector: createPageSelector }).catch(
      (domError) => {
        if (!(domError instanceof PinchTabHttpError) || domError.status !== 409) {
          throw error;
        }
      },
    );
  }

  const findDialogPrimarySelector = () =>
    api.evaluate<string | null>(`(() => {
      ${cssPathFunction()}
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden' &&
          Number(style.opacity || 1) > 0.05;
      };
      const dialog = [...document.querySelectorAll('[role="dialog"], [aria-modal="true"]')]
        .filter(visible)
        .at(-1);
      if (!dialog) return null;
      const controls = [...dialog.querySelectorAll(
        '[role="button"], button, a[role="link"], a[tabindex="0"]'
      )].filter((el) => {
        if (!visible(el)) return false;
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width >= 100 && rect.height >= 30 &&
          style.pointerEvents !== 'none' &&
          !el.disabled && el.getAttribute('aria-disabled') !== 'true';
      });
      controls.sort((left, right) => {
        const a = left.getBoundingClientRect();
        const b = right.getBoundingClientRect();
        return b.width - a.width || a.left - b.left || a.top - b.top;
      });
      return controls[0] ? cssPath(controls[0]) : null;
    })()`);

  const clickDialogPrimary = async (stepLabel: string): Promise<void> => {
    let selector: string | null = null;
    for (let attempt = 0; attempt < 12 && !selector; attempt++) {
      selector = await findDialogPrimarySelector();
      if (!selector) await sleep(350);
    }
    if (!selector) {
      throw new AppError(
        "FACEBOOK_DIALOG_PRIMARY_CONTROL_NOT_FOUND",
        `${stepLabel}找不到主操作控件`,
      );
    }
    debug(`${stepLabel}：点击结构主控件`);
    try {
      await api.action({ kind: "click", selector });
    } catch {
      await api.action({ kind: "click", selector, mode: "dom" }).catch(() => undefined);
    }
    await sleep(500);
  };

  await api.waitForExpression(
    `(() => {
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      };
      const dialog = [...document.querySelectorAll('[role="dialog"], [aria-modal="true"]')]
        .filter(visible)
        .at(-1);
      if (!dialog) return false;
      const radioCount = [...dialog.querySelectorAll('input[type="radio"]')]
        .filter(visible).length;
      const hasPrimary = [...dialog.querySelectorAll(
        '[role="button"], button, a[role="link"], a[tabindex="0"]'
      )].some((el) => {
        if (!visible(el)) return false;
        const rect = el.getBoundingClientRect();
        return rect.width >= 100 && rect.height >= 30 &&
          !el.disabled && el.getAttribute('aria-disabled') !== 'true';
      });
      return radioCount >= 2 || hasPrimary;
    })()`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook Create Page 弹窗",
  );

  const initialRadioCount = await api.evaluate<number>(`(() => {
    const dialog = [...document.querySelectorAll('[role="dialog"], [aria-modal="true"]')].at(-1);
    return dialog
      ? [...dialog.querySelectorAll('input[type="radio"]')].filter((input) => {
          const rect = input.getBoundingClientRect();
          return rect.width > 1 && rect.height > 1;
        }).length
      : 0;
  })()`);
  if (initialRadioCount < 2) {
    await clickDialogPrimary("Facebook Create new Page 介绍页");
  }

  await api.waitForExpression(
    `[...document.querySelectorAll('[role="dialog"], [aria-modal="true"]')].some((dialog) => {
      const rect = dialog.getBoundingClientRect();
      if (rect.width < 100 || rect.height < 100) return false;
      return [...dialog.querySelectorAll('input[type="radio"]')].filter((input) => {
        const r = input.getBoundingClientRect();
        return r.width > 1 && r.height > 1;
      }).length >= 2;
    })`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook Create Page 类型选择",
  );
  const firstRadioSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const dialog = [...document.querySelectorAll('[role="dialog"], [aria-modal="true"]')].at(-1);
    const radio = [...(dialog?.querySelectorAll('input[type="radio"]') || [])].find((input) => {
      const rect = input.getBoundingClientRect();
      return rect.width > 1 && rect.height > 1 && !input.disabled;
    });
    return radio ? cssPath(radio) : null;
  })()`);
  if (!firstRadioSelector) {
    throw new AppError("FACEBOOK_PUBLIC_PAGE_OPTION_NOT_FOUND", "Create Page 中找不到页面类型选项");
  }
  try {
    await api.action({ kind: "click", selector: firstRadioSelector });
  } catch {
    await api.check(firstRadioSelector);
  }
  await api.waitForExpression(
    `(() => {
      const input = document.querySelector(${JSON.stringify(firstRadioSelector)});
      return !!input && input.checked === true;
    })()`,
    5_000,
    "Facebook Create Page 类型已选中",
  );
  await clickDialogPrimary("Facebook Create Page 类型继续");

  const creationFormExpression = `location.href.includes('/pages/creation') ||
    (document.readyState === 'complete' && [...document.querySelectorAll('input')].some((input) => {
      const rect = input.getBoundingClientRect();
      return input.type === 'text' && rect.width >= 200 && rect.height >= 30;
    }))`;
  let creationFormReady = await api.evaluate<boolean>(creationFormExpression);
  for (let step = 0; step < 3 && !creationFormReady; step++) {
    await api.waitForExpression(
      `(location.href.includes('/pages/creation') ||
        (document.readyState === 'complete' && [...document.querySelectorAll('input')].some((input) => {
          const rect = input.getBoundingClientRect();
          return input.type === 'text' && rect.width >= 200 && rect.height >= 30;
        }))) ||
       [...document.querySelectorAll('[role="dialog"], [aria-modal="true"]')].some((dialog) =>
         [...dialog.querySelectorAll(
           '[role="button"], button, a[role="link"], a[tabindex="0"]'
         )].some((control) => {
           const rect = control.getBoundingClientRect();
           const style = getComputedStyle(control);
           return rect.width >= 100 && rect.height >= 30 &&
             style.pointerEvents !== 'none' &&
             !control.disabled && control.getAttribute('aria-disabled') !== 'true';
         })
       )`,
      10_000,
      "Facebook Create Page 下一步",
    );
    creationFormReady = await api.evaluate<boolean>(creationFormExpression);
    if (creationFormReady) break;
    await clickDialogPrimary("Facebook Create new Page 介绍页");
  }

  await api.waitForExpression(
    creationFormExpression,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook Create page 表单",
  );
  await jitter(options, 1);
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
      if (!clickedSave) debug(`${label}已直接应用，无需额外保存`);
      else debug(`${label}保存完成`);
      return;
    }
  }
  if (clickedSave) {
    debug(`${label}保存操作已完成`);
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
      const visible = (el) => {
        const style = getComputedStyle(el);
        return el.getClientRects().length > 0 &&
          style.display !== 'none' && style.visibility !== 'hidden' &&
          Number(style.opacity || 1) > 0.05;
      };
      return [...document.querySelectorAll('button, a, [role="button"], input[type="submit"]')].some((el) => {
        const disabled = el.disabled || el.getAttribute('aria-disabled') === 'true';
        return !disabled && visible(el);
      });
    })()`,
    timeoutMs,
    stepLabel,
  );
  const secondary = labels.some((label) => /^(skip|passer|跳过)$/i.test(label.trim()));
  const clicked = await api.evaluate<boolean>(`(() => {
    const visible = (el) => {
      const style = getComputedStyle(el);
      return el.getClientRects().length > 0 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        Number(style.opacity || 1) > 0.05;
    };
    const dialogs = [...document.querySelectorAll(
      '[role="dialog"], [role="alertdialog"], [aria-modal="true"]'
    )].filter(visible);
    const scope = dialogs.at(-1) || document;
    const controls = [...scope.querySelectorAll(
      'button, a, [role="button"], input[type="submit"], a[tabindex="0"]'
    )].filter((el) => {
      if (!visible(el) || el.disabled || el.getAttribute('aria-disabled') === 'true') return false;
      return el.getAttribute('aria-current') !== 'step';
    });
    if (!controls.length) return false;
    const target = ${secondary ? "controls[Math.max(0, controls.length - 2)]" : "controls[controls.length - 1]"};
    if (!target) return false;
    target.click();
    return true;
  })()`);
  if (!clicked) {
    throw new AppError("FACEBOOK_WIZARD_CONTROL_NOT_FOUND", `${stepLabel}找不到可点击按钮`);
  }
  debug(`${stepLabel}：已定位结构主控件`);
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
  debug("检测到浏览器系统模态弹窗，使用 Enter 确认离开");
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
    if (/Use Page|Utiliser la Page|使用主页/i.test(text)) {
      await clickFacebookStructuralAction(api, "primary");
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
    await clickFacebookStructuralAction(api, "primary");
    await sleep(3000);
  }
  throw new AppError("FACEBOOK_PAGE_SWITCH_INCOMPLETE", `连续三次仍无法切换到 ${pageName} 管理身份`);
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

  const currentUrl = new URL(await api.url());
  currentUrl.searchParams.set("sk", "about");
  await api.navigate(currentUrl.toString());
  await api.waitForExpression(
    `document.readyState === 'complete' && !!document.querySelector('[role="main"]')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    "Facebook 主页 Bio 页面",
  );
  if ((await api.bodyText()).includes(bio)) {
    log(`主页 Bio 已存在，跳过：${bio}`);
    return;
  }
  const bioEntrySelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const main = document.querySelector('[role="main"]');
    if (!main) return null;
    const headings = [...main.querySelectorAll('h2, h3')].filter(visible);
    for (const heading of headings) {
      let cursor = heading.parentElement;
      for (let depth = 0; cursor && depth < 4; depth++, cursor = cursor.parentElement) {
        const control = [...cursor.querySelectorAll('[role="button"], button, a[role="link"]')]
          .find((el) => {
            const rect = el.getBoundingClientRect();
            return visible(el) &&
              rect.width >= 40 && rect.height >= 24 &&
              !el.disabled &&
              el.getAttribute('aria-disabled') !== 'true';
          });
        if (control) return cssPath(control);
      }
    }
    return null;
  })()`);
  if (!bioEntrySelector) {
    throw new AppError("FACEBOOK_ADD_BIO_NOT_FOUND", "Facebook Website About Intro 找不到 Bio 入口");
  }
  debug("Facebook About Bio 入口已定位");
  await api.clickCenter(bioEntrySelector).catch(async () => {
    await api.action({ kind: "click", selector: bioEntrySelector, mode: "dom" });
  });
  await api.waitForExpression(
    `[...document.querySelectorAll(
      '[contenteditable="true"][role="textbox"], textarea, [contenteditable="true"]'
    )].some((el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 50 && rect.height > 20 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    })`,
    60_000,
    "Facebook About Bio 输入框",
  );
  const bioInputSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const editor = [...document.querySelectorAll(
      '[contenteditable="true"][role="textbox"], textarea, [contenteditable="true"]'
    )].find((el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 50 && rect.height > 20 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    });
    return editor ? cssPath(editor) : null;
  })()`);
  if (!bioInputSelector) {
    throw new AppError("FACEBOOK_ABOUT_YOU_NOT_FOUND", "Facebook About you 找不到输入框");
  }
  await api.clickCenter(bioInputSelector);
  await api.action({ kind: "press", key: "ctrl+a" }).catch(() => undefined);
  await api.insertTextViaCdp(bio);
  await api.waitForExpression(
    `(() => {
      const editor = document.querySelector(${JSON.stringify(bioInputSelector)});
      return String(editor?.innerText || editor?.value || '').includes(${JSON.stringify(bio)});
    })()`,
    10_000,
    "Facebook About Bio 已填写",
  );
  await sleep(500);
  await clickFacebookWizardControl(api, [], "Facebook About Bio 保存", 15_000);
  await api.waitForExpression(
    `!document.querySelector(${JSON.stringify(bioInputSelector)})`,
    10_000,
    "Facebook About Bio 保存完成",
  ).catch(() => undefined);
  await sleep(1_000);
  log("Facebook About you 已保存");
}

async function fillFacebookPageLocation(
  api: PinchTabApi,
  page: FacebookPage,
  options: CliOptions,
): Promise<void> {
  const detailsUrl = new URL(page.url);
  detailsUrl.searchParams.set("sk", "directory_personal_details");
  await api.navigate(detailsUrl.toString());
  await api.waitForExpression(
    `document.readyState === 'complete' && !!document.querySelector('[role="main"]')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    `Facebook 主页 ${page.name} About`,
  );
  const findCityInputSelector = () => api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const main = document.querySelector('[role="main"]');
    if (!main) return null;
    const input = [...main.querySelectorAll('[role="combobox"]')].find((el) => {
      const style = getComputedStyle(el);
      const meta = [
        el.getAttribute('aria-label'),
        el.getAttribute('placeholder'),
        el.getAttribute('name'),
      ].filter(Boolean).join(' ');
      return el.getClientRects().length > 0 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        !el.disabled &&
        (/city|ville|城市/i.test(meta) ||
          !/country|pays|国家/i.test(meta));
    });
    return input ? cssPath(input) : null;
  })()`);
  let cityInputSelector = await findCityInputSelector();
  const findCityButtonSelector = () => api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const main = document.querySelector('[role="main"]');
    if (!main) return null;
    const headings = [...main.querySelectorAll('h1, h2, h3')].filter(visible);
    const sectionHeading = headings[1];
    let cursor = sectionHeading?.parentElement;
    for (let depth = 0; cursor && depth < 5; depth++, cursor = cursor.parentElement) {
      const button = [...cursor.querySelectorAll('[role="button"], button')].find((el) => {
        const rect = el.getBoundingClientRect();
        return visible(el) &&
          rect.width >= 100 && rect.height >= 28 &&
          !el.disabled &&
          el.getAttribute('aria-disabled') !== 'true';
      });
      if (button) return cssPath(button);
    }
    return null;
  })()`);
  let cityButtonSelector = await findCityButtonSelector();
  const cityControlDeadline = Date.now() + 30000;
  while (Date.now() < cityControlDeadline && !cityInputSelector && !cityButtonSelector) {
    await sleep(500);
    cityInputSelector = await findCityInputSelector();
    cityButtonSelector = await findCityButtonSelector();
  }
  if (!cityInputSelector) {
    if (!cityButtonSelector) {
      throw new AppError("FACEBOOK_LOCATION_INPUT_NOT_FOUND", "Personal details 找不到 Current city");
    }
    await api.clickCenter(cityButtonSelector).catch(async () => {
      await api.action({ kind: "click", selector: cityButtonSelector, mode: "dom" });
    });
    const inputDeadline = Date.now() + 30000;
    while (Date.now() < inputDeadline && !cityInputSelector) {
      await sleep(500);
      cityInputSelector = await findCityInputSelector();
    }
  }
  if (!cityInputSelector) {
    throw new AppError("FACEBOOK_LOCATION_INPUT_NOT_FOUND", "Current city 编辑器未出现");
  }
  await api.action({ kind: "fill", selector: cityInputSelector, text: "the United States" });

  const fourthOptionPressed = await api.waitForExpression(
    `[...document.querySelectorAll('[role="option"]')].filter((el) => {
      const rect = el.getBoundingClientRect();
      return rect.width > 1 && rect.height > 1;
    }).length >= 4`,
    60_000,
    "Facebook Location 建议列表",
  ).then(async () => api.evaluate<string | null>(`(() => {
    const option = [...document.querySelectorAll('[role="option"]')]
      .filter((el) => el.getClientRects().length > 0)[3];
    if (!option) return null;
    const text = (option.innerText || '').replace(/\\s+/g, ' ').trim();
    option.click();
    return text;
  })()`)).catch(() => null);
  if (!fourthOptionPressed) {
    throw new AppError(
      "FACEBOOK_LOCATION_NEW_YORK_NOT_FOUND",
      "Current city 建议列表中没有找到第 4 个 New York",
    );
  }
  debug(`Facebook Location 第 4 个建议：${fourthOptionPressed}`);
  await sleep(1000);

  await clickFacebookWizardControl(api, [], "Current city save", 15_000);
  const saveConfirmDeadline = Date.now() + 10000;
  while (Date.now() < saveConfirmDeadline) {
    await sleep(500);
    const editorStillOpen = await findCityInputSelector();
    if (!editorStillOpen) break;
  }
  await dismissBrowserDialogIfPresent(api);
  await sleep(3000);
  log("Facebook Location 已设置为 New York, New York");
}

async function selectFacebookPageCreatorType(api: PinchTabApi): Promise<boolean> {
  const initial = await api.evaluate<{
    found: boolean;
    checked: boolean;
  }>(`(() => {
    const radio = [...document.querySelectorAll('input[type="radio"]')].find(
      (el) => (el.value || '').toUpperCase() === 'CREATOR',
    );
    if (!radio) return { found: false, checked: false };
    const isChecked = () =>
      radio.checked || radio.getAttribute('aria-checked') === 'true';
    if (!isChecked()) radio.click();
    return { found: true, checked: isChecked() };
  })()`);

  if (!initial.found) return false;
  if (!initial.checked) {
    await api.waitForExpression(
      `[...document.querySelectorAll('input[type="radio"]')].some(
        (el) => (el.value || '').toUpperCase() === 'CREATOR' &&
          (el.checked || el.getAttribute('aria-checked') === 'true'),
      )`,
      3_000,
      "Facebook 主页类型 Creator 已选中",
    );
  }
  log("Facebook 主页类型已选择 Creator");
  return true;
}

async function uploadFacebookCreationWizardBranding(
  api: PinchTabApi,
  options: CliOptions,
): Promise<void> {
  const clickAddButton = (kind: "profile" | "cover") =>
    api.evaluate<boolean>(`(() => {
      const visible = (el) =>
        el.getClientRects().length > 0 &&
        getComputedStyle(el).display !== 'none' &&
        getComputedStyle(el).visibility !== 'hidden' &&
        !el.disabled &&
        el.getAttribute('aria-disabled') !== 'true';
      const dialogs = [...document.querySelectorAll(
        '[role="dialog"], [aria-modal="true"]'
      )].filter(visible);
      const scope = dialogs.at(-1) || document.querySelector('[role="main"]') || document;
      const all = [...scope.querySelectorAll(
        'button, [role="button"], label, [tabindex="0"]'
      )].filter(visible);
      const imageControls = all.filter((el) => !!el.querySelector('img'));
      const target =
        ${JSON.stringify(kind)} === 'profile'
          ? imageControls[0] || all[0]
          : imageControls[1] || imageControls[0] || all.at(-1);
      if (!target) return false;
      target.click();
      return true;
    })()`);

  const markNextImageInput = (marker: string) =>
    api.evaluate<string | null>(`(() => {
      const input = [...document.querySelectorAll('input[type="file"]')]
        .find((el) =>
          /image|photo/i.test(el.getAttribute('accept') || 'image') &&
          !el.hasAttribute('data-facebook-create-image')
        );
      if (!input) return null;
      input.setAttribute('data-facebook-create-image', ${JSON.stringify(marker)});
      return '[data-facebook-create-image="${marker}"]';
    })()`);

  const uploadOne = async (
    kind: "profile" | "cover",
    label: string,
  ): Promise<void> => {
    let inputSelector = await markNextImageInput(kind);
    if (!inputSelector) {
      const clicked = await clickAddButton(kind);
      if (!clicked) {
        throw new AppError(
          `FACEBOOK_WIZARD_${kind.toUpperCase()}_BUTTON_NOT_FOUND`,
          `创建主页向导找不到${label}入口`,
        );
      }
      inputSelector = await api.waitForExpression(
        `(() => {
          const input = [...document.querySelectorAll('input[type="file"]')]
            .find((el) =>
              /image|photo/i.test(el.getAttribute('accept') || 'image') &&
              !el.hasAttribute('data-facebook-create-image')
            );
          if (!input) return false;
          input.setAttribute('data-facebook-create-image', ${JSON.stringify(kind)});
          return true;
        })()`,
        30_000,
        `创建主页向导${label}文件输入`,
      ).then(() => `[data-facebook-create-image="${kind}"]`).catch(() => null);
    }
    if (!inputSelector) {
      throw new AppError(
        `FACEBOOK_WIZARD_${kind.toUpperCase()}_INPUT_NOT_FOUND`,
        `创建主页向导找不到${label}上传输入`,
      );
    }
    await api.upload(inputSelector, FACEBOOK_LOGO_PATH, "base64");
    await saveFacebookImageEditor(api, label);
    await jitter(options, 1);
  };

  await uploadOne("profile", "主页头像");
  await uploadOne("cover", "主页封面");
  log("创建主页向导：头像和封面已上传");
}

async function completeFacebookPageCreationWizardStructural(
  api: PinchTabApi,
  options: CliOptions,
): Promise<void> {
  await api.waitForExpression(
    `!/\\/pages\\/(?:create|creation)/i.test(location.pathname) ||
     [...document.querySelectorAll('[role="dialog"], [aria-modal="true"]')].some((dialog) => {
       const style = getComputedStyle(dialog);
       return style.display !== 'none' && style.visibility !== 'hidden';
     })`,
    180_000,
    "Facebook 创建主页提交后页面",
  );

  const creatorSelected = await selectFacebookPageCreatorType(api);
  if (!creatorSelected) {
    debug("Facebook 创建后未出现页面类型选择，继续检查向导");
  }

  let wizardBrandingHandled = false;
  for (let step = 0; step < 10; step++) {
    const state = await api.evaluate<{
      fingerprint: string;
      dialogVisible: boolean;
      stillCreating: boolean;
      imageInputSelectors: string[];
      controlCount: number;
    }>(`(() => {
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden' &&
          Number(style.opacity || 1) > 0.05;
      };
      const dialogs = [...document.querySelectorAll('[role="dialog"], [aria-modal="true"]')]
        .filter(visible);
      const dialog = dialogs.at(-1);
      const imageInputs = [...document.querySelectorAll(
        'input[type="file"][accept*="image"], input[type="file"][accept*="photo"]'
      )].filter(visible);
      const controls = [...(dialog || document).querySelectorAll(
        '[role="button"], button, a[role="link"], a[tabindex="0"]'
      )].filter((el) => {
        if (!visible(el)) return false;
        return !el.disabled && el.getAttribute('aria-disabled') !== 'true';
      });
      const fingerprintSource =
        (dialog?.innerText || '') + '|' +
        controls.map((control) => {
          return [control.tagName, control.getAttribute('role'), control.getAttribute('aria-disabled'),
            control.getAttribute('aria-label'), control.innerText].join(':');
        }).join('|');
      return {
        fingerprint: fingerprintSource,
        dialogVisible: !!dialog,
        stillCreating: /\\/pages\\/(?:create|creation)/i.test(location.pathname),
        imageInputSelectors: imageInputs.map((input, index) => {
          const marker = 'page-wizard-image-' + index;
          input.setAttribute('data-facebook-upload-target', marker);
          return '[data-facebook-upload-target="' + marker + '"]';
        }),
        controlCount: controls.length,
      };
    })()`);

    if (!state.dialogVisible && !state.stillCreating) {
      log("Facebook 主页创建后已进入主页页面");
      return;
    }

    if (state.imageInputSelectors.length > 0) {
      for (const selector of state.imageInputSelectors.slice(0, 2)) {
        await api.setFileInputFilesViaCdp(selector, FACEBOOK_LOGO_PATH).catch(() => undefined);
      }
      await sleep(1_000);
    }

    if (!wizardBrandingHandled) {
      const brandingStep = await api.evaluate<boolean>(`(() => {
        const visible = (el) =>
          el.getClientRects().length > 0 &&
          getComputedStyle(el).display !== 'none' &&
          getComputedStyle(el).visibility !== 'hidden';
        const dialogs = [...document.querySelectorAll(
          '[role="dialog"], [aria-modal="true"]'
        )].filter(visible);
        const scope = dialogs.at(-1) || document.querySelector('[role="main"]') || document;
        const controls = [...scope.querySelectorAll(
          '[role="button"], button, label, [tabindex="0"]'
        )].filter(visible);
        return controls.filter((el) => !!el.querySelector('img')).length >= 2;
      })()`).catch(() => false);
      if (brandingStep) {
        await uploadFacebookCreationWizardBranding(api, options);
        wizardBrandingHandled = true;
        continue;
      }
    }

    if (state.controlCount === 0) {
      await sleep(700);
      continue;
    }
    debug(`Facebook 主页向导步骤 ${step + 1}：点击结构主控件`);
    await clickFacebookStructuralAction(api, "primary");
    await api.waitForExpression(
      `(() => {
        const dialogs = [...document.querySelectorAll('[role="dialog"], [aria-modal="true"]')]
          .filter((dialog) => {
            const style = getComputedStyle(dialog);
            return style.display !== 'none' && style.visibility !== 'hidden';
          });
        const dialog = dialogs.at(-1);
        const source =
          (dialog?.innerText || '') + '|' +
          [...(dialog || document).querySelectorAll('[role="button"], button, a[role="link"], a[tabindex="0"]')]
            .map((control) => {
              return [control.tagName, control.getAttribute('role'), control.getAttribute('aria-disabled'),
                control.getAttribute('aria-label'), control.innerText].join(':');
            }).join('|');
        return source !== ${JSON.stringify(state.fingerprint)} ||
          !/\\/pages\\/(?:create|creation)/i.test(location.pathname);
      })()`,
      8_000,
      `Facebook 主页创建向导弹窗步骤 ${step + 1}`,
    ).catch(() => undefined);
    await jitter(options, 0.4);
  }
  debug("Facebook 主页创建向导已处理到稳定状态");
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

  const nameInputSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const input = [...document.querySelectorAll('input[type="text"]')].find((el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width >= 200 && rect.height >= 30 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        !el.disabled && !el.readOnly;
    });
    return input ? cssPath(input) : null;
  })()`);
  if (!nameInputSelector) {
    throw new AppError("PAGE_NAME_FIELD_NOT_FOUND", "Facebook 创建主页页找不到页面名称输入框");
  }
  await api.setInputValue(nameInputSelector, draft.name, "Facebook 主页名称");
  await jitter(options, 0.8);

  {
    const categoryInputSelector = await api.evaluate<string | null>(`(() => {
      ${cssPathFunction()}
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      };
      const input = [...document.querySelectorAll('input[role="combobox"]')]
        .find((el) =>
          visible(el) &&
          !el.disabled &&
          el.type === 'search' &&
          /category|catégorie|类别/i.test(
            el.getAttribute('aria-label') || el.getAttribute('placeholder') || ''
          )
        );
      return input ? cssPath(input) : null;
    })()`);
    if (categoryInputSelector) {
      const categoryQuery = "Episode";
      await api.action({ kind: "click", selector: categoryInputSelector, mode: "dom" });
      await api.setInputValue(categoryInputSelector, categoryQuery, "Facebook 主页类别搜索");
      await api.waitForExpression(
        `[...document.querySelectorAll('[role="option"]')].some((el) => {
          const rect = el.getBoundingClientRect();
          const style = getComputedStyle(el);
          return rect.width > 2 && rect.height > 2 &&
            style.display !== 'none' && style.visibility !== 'hidden' &&
            (el.innerText || el.getAttribute('aria-label') || '')
              .toLocaleLowerCase().includes(${JSON.stringify(categoryQuery.toLocaleLowerCase())});
        })`,
        60000,
        "Facebook 主页类别建议",
      );
      await jitter(options, 0.4);
      const optionSelector = await api.evaluate<string | null>(`(() => {
        ${cssPathFunction()}
        const option = [...document.querySelectorAll('[role="option"]')].find((el) => {
          const rect = el.getBoundingClientRect();
          const style = getComputedStyle(el);
          return rect.width > 2 && rect.height > 2 &&
            style.display !== 'none' && style.visibility !== 'hidden' &&
            (el.innerText || el.getAttribute('aria-label') || '')
              .toLocaleLowerCase().includes(${JSON.stringify(categoryQuery.toLocaleLowerCase())});
        });
        return option ? cssPath(option) : null;
      })()`);
      if (!optionSelector) {
        throw new AppError(
          "PAGE_CATEGORY_NOT_FOUND",
          "Facebook 类别搜索结果中没有可选项",
        );
      }
      const categoryOptionTargetSelector = await api.evaluate<string | null>(`(() => {
        const option = document.querySelector(${JSON.stringify(optionSelector)});
        const target =
          option?.querySelector('[aria-describedby]') ||
          option?.querySelector('div[tabindex="-1"]') ||
          option?.querySelector('div');
        if (!target) return null;
        target.setAttribute('data-facebook-category-target', 'selected');
        return '[data-facebook-category-target="selected"]';
      })()`);
      if (!categoryOptionTargetSelector) {
        throw new AppError(
          "PAGE_CATEGORY_OPTION_NOT_CLICKABLE",
          "Facebook 类别选项没有可点击的 DOM 子节点",
        );
      }
      await api.action({ kind: "click", selector: categoryOptionTargetSelector });
      await api.waitForExpression(
        `(() => {
          const nameInput = document.querySelector('input[type="text"]');
          const categoryInput = document.querySelector(
            'input[role="combobox"][aria-label="Category (required)"]'
          );
          const scope =
            nameInput?.closest('form') ||
            nameInput?.closest('[role="main"]') ||
            document;
          const createButton = [...scope.querySelectorAll('[role="button"], button')]
            .find((el) =>
              /^Create Page$/i.test(
                (el.innerText || el.getAttribute('aria-label') || '')
                  .replace(/\\s+/g, ' ').trim()
              )
            );
          return !!categoryInput &&
            categoryInput.getAttribute('aria-expanded') === 'false' &&
            !!createButton &&
            createButton.getAttribute('aria-disabled') !== 'true' &&
            !createButton.disabled;
        })()`,
        10_000,
        "Facebook 主页类别已选中",
      );
      debug(`Facebook 主页类别已选中：${categoryQuery}`);
      await jitter(options, 0.6);
    } else {
      throw new AppError("PAGE_CATEGORY_FIELD_NOT_FOUND", "创建主页页找不到类别字段");
    }
  }

  const bioInputSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const textarea = [...document.querySelectorAll('textarea')]
      .find((el) =>
        visible(el) &&
        !el.disabled &&
        !el.readOnly
      );
    return textarea ? cssPath(textarea) : null;
  })()`);
  if (!bioInputSelector) {
    throw new AppError("PAGE_BIO_FIELD_NOT_FOUND", "创建主页页找不到 Bio 输入框");
  }
  const bioText = cleanText(draft.bio || draft.sign).slice(0, 255);
  if (!bioText) {
    throw new AppError("PAGE_BIO_TEXT_MISSING", `主页 ${draft.name} 没有可填写的 Bio 文案`);
  }
  await api.setInputValue(bioInputSelector, bioText, "Facebook 主页 Bio");
  await api.waitForExpression(
    `(() => {
      const input = document.querySelector(${JSON.stringify(bioInputSelector)});
      return !!input && String(input.value || '') === ${JSON.stringify(bioText)};
    })()`,
    10_000,
    `主页 ${draft.name} Bio 已填写`,
  );
  debug(`Facebook 主页 Bio 已填写：${draft.name}`);

  const createButtonCondition = `(() => {
    const nameInput = document.querySelector('input[type="text"]');
    const scope = nameInput?.closest('form') || nameInput?.closest('[role="main"]') || document;
    return [...scope.querySelectorAll('button, [role="button"], input[type="submit"]')].some((el) => {
      const style = getComputedStyle(el);
      const disabled =
        el.disabled ||
        el.getAttribute('aria-disabled') === 'true' ||
        style.pointerEvents === 'none';
      return !disabled &&
        /^Create Page$/i.test(
          (el.innerText || el.value || el.getAttribute('aria-label') || '')
            .replace(/\s+/g, ' ').trim()
        ) &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        Number(style.opacity || 1) >= 0.05;
    });
  })()`;
  await api.waitForExpression(
    createButtonCondition,
    FACEBOOK_AUTH_TIMEOUT_MS,
    `主页 ${draft.name} 创建按钮可点击`,
  );
  const createButtonSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const nameInput = document.querySelector('input[type="text"]');
    const scope = nameInput?.closest('form') || nameInput?.closest('[role="main"]') || document;
    const button = [...scope.querySelectorAll('button, [role="button"], input[type="submit"]')]
      .find((el) => {
        return !el.disabled &&
          el.getAttribute('aria-disabled') !== 'true' &&
          /^Create Page$/i.test(
            (el.innerText || el.value || el.getAttribute('aria-label') || '')
              .replace(/\s+/g, ' ').trim()
          );
      });
    return button ? cssPath(button) : null;
  })()`);
  if (!createButtonSelector) {
    throw new AppError("PAGE_CREATE_BUTTON_NOT_FOUND", "创建主页页找不到主创建按钮");
  }
  await api.clickCenter(createButtonSelector);
  const creationStarted = await api.waitForExpression(
    `!/\\/pages\\/(?:create|creation)/i.test(location.pathname) ||
     [...document.querySelectorAll('[role="dialog"], [aria-modal="true"]')].some((dialog) => {
       const style = getComputedStyle(dialog);
       return style.display !== 'none' && style.visibility !== 'hidden' &&
         ([...dialog.querySelectorAll('input[type="file"]')].length > 0 ||
          [...dialog.querySelectorAll('[role="button"], button, a[role="link"]')].length > 0);
     })`,
    30_000,
    `主页 ${draft.name} 创建启动`,
  ).then(() => true).catch(() => false);
  if (!creationStarted) {
    const pageText = await api.bodyText().catch(() => "");
    throw new AppError(
      "FACEBOOK_PAGE_CREATE_NOT_STARTED",
      `Facebook 未开始创建主页，可能触发了创建频率限制：${pageText.slice(-500)}`,
    );
  }
  await completeFacebookPageCreationWizardStructural(api, options);
  await api.waitForExpression(
    `!/\\/pages\\/(?:create|creation)/i.test(location.pathname) ||
     (!document.querySelector('input[type="text"]') && !!document.querySelector('[role="main"]'))`,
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

async function getMetaBusinessSuiteUrlFromPageDirect(
  api: PinchTabApi,
  page: FacebookPage,
): Promise<string> {
  await api.navigate(page.url);
  await api.waitForExpression(
    `document.readyState === 'complete' && !!document.querySelector('[role="main"]')`,
    FACEBOOK_AUTH_TIMEOUT_MS,
    `Facebook 主页 ${page.name}`,
  );
  return getMetaBusinessSuiteUrlForPage(api, page);
}

function directCrossPageReelsComposerUrl(assetId: string): string {
  const url = new URL("https://business.facebook.com/latest/reels_composer/");
  url.searchParams.set("ref", "biz_web_home_post_to_multiple_pages");
  url.searchParams.set("asset_id", assetId);
  url.searchParams.set("context_ref", "HOME");
  return url.toString();
}

async function openDirectCrossPageReelsComposer(
  pageApi: PinchTabApi,
  page: FacebookPage,
  composerUrl: string,
): Promise<PinchTabApi> {
  const suiteApi = await pageApi.openTab(composerUrl);
  try {
    await suiteApi.waitForExpression(
      `location.href.includes('reels_composer') &&
       [...document.querySelectorAll('[role="combobox"]')].some((el) => {
         return el.getClientRects().length > 0;
       }) &&
       [...document.querySelectorAll('button, [role="button"]')].some((el) => {
         const iconPath = el.querySelector('svg path');
         return iconPath &&
           String(iconPath.getAttribute('d') || '').startsWith('M3.613 1.176') &&
           el.getClientRects().length > 0;
       })`,
      120_000,
      `跨主页 Reel 编辑器直连（${page.name}）`,
    );
    return suiteApi;
  } catch (error) {
    await suiteApi.close().catch(() => undefined);
    throw error;
  }
}

async function openCrossPageReelsComposer(
  api: PinchTabApi,
  businessUrl: string,
): Promise<void> {
  await api.navigate(businessUrl);
  await api.waitForExpression(
    `document.readyState === 'complete' && /Meta Business Suite/i.test(document.title) &&
     [...document.querySelectorAll(
       '[role="button"][aria-haspopup="menu"], button[aria-haspopup="menu"]'
     )].some((el) => {
       return el.getClientRects().length > 0 &&
         /^More$/i.test((el.innerText || el.getAttribute('aria-label') || '').trim());
     })`,
    120_000,
    "Meta Business Suite 跨主页入口",
  );
  const moreSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const buttons = [...document.querySelectorAll(
      '[role="button"][aria-haspopup="menu"], button[aria-haspopup="menu"]'
    )].filter((el) => {
      return el.getClientRects().length > 0 &&
        /^More$/i.test((el.innerText || el.getAttribute('aria-label') || '').trim());
    });
    const button = buttons[0];
    return button ? cssPath(button) : null;
  })()`);
  if (!moreSelector) {
    throw new AppError("META_CROSSPAGE_MORE_NOT_FOUND", "找不到 Business Suite More");
  }
  await api.action({ kind: "click", selector: moreSelector, mode: "dom" });
  await api.waitForExpression(
    `[...document.querySelectorAll('[role="menu"]')].some((menu) => {
      return menu.getClientRects().length > 0 &&
        menu.querySelectorAll('[role="menuitem"]').length >= 2;
    })`,
    30_000,
    "Post reel across Pages 菜单",
  );
  const crossPageSelector = await api.evaluate<string | null>(`(() => {
    ${cssPathFunction()}
    const menu = [...document.querySelectorAll('[role="menu"]')].find((candidate) => {
      return candidate.getClientRects().length > 0 &&
        candidate.querySelectorAll('[role="menuitem"]').length >= 2;
    });
    const item = [...(menu?.querySelectorAll('[role="menuitem"]') || [])].find((candidate) =>
      /Post reel across Pages/i.test(
        candidate.innerText || candidate.getAttribute('aria-label') || ''
      )
    ) || null;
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
     [...document.querySelectorAll('[role="combobox"]')].some((el) => {
       return el.getClientRects().length > 0;
     }) &&
     [...document.querySelectorAll('button, [role="button"]')].some((el) => {
       const iconPath = el.querySelector('svg path');
       return iconPath &&
         String(iconPath.getAttribute('d') || '').startsWith('M3.613 1.176') &&
         el.getClientRects().length > 0;
     })`,
    120_000,
    "Post reel across Pages 编辑器",
  );
}

async function selectCrossPageTargets(
  api: PinchTabApi,
  _pageNames: string[],
): Promise<void> {
  await api.waitForExpression(
    `[...document.querySelectorAll('[role="combobox"]')].some((el) => {
      const style = getComputedStyle(el);
      return el.getClientRects().length > 0 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        !el.disabled;
    })`,
    60_000,
    "跨主页 Post to 选择器",
  );
  const opened = await api.evaluate<boolean>(`(() => {
    const combo = [...document.querySelectorAll('[role="combobox"]')].find((el) => {
      const style = getComputedStyle(el);
      return el.getClientRects().length > 0 &&
        style.display !== 'none' &&
        style.visibility !== 'hidden' &&
        !el.disabled &&
        el.getAttribute('aria-disabled') !== 'true';
    });
    if (!combo) return false;
    combo.setAttribute('data-codex-crosspage-target', 'combo');
    combo.click();
    return true;
  })()`);
  if (!opened) {
    throw new AppError("META_CROSSPAGE_TARGET_NOT_FOUND", "跨主页编辑器找不到 Post to");
  }
  await api.waitForExpression(
    `[...document.querySelectorAll('[role="listbox"][aria-multiselectable="true"]')].some(
      (listbox) =>
        listbox.getClientRects().length > 0 &&
        listbox.querySelectorAll('[role="option"]').length >= 2
    )`,
    30_000,
    "跨主页目标列表",
  );

  const selectedNames: string[] = [];
  for (let attempt = 0; attempt < 12; attempt++) {
    const result = await api.evaluate<{
      done: boolean;
      label: string;
      total: number;
    }>(`(() => {
      const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
      const listbox = [...document.querySelectorAll(
        '[role="listbox"][aria-multiselectable="true"]'
      )].find((el) => el.getClientRects().length > 0);
      if (!listbox) return { done: false, label: '', total: 0 };
      const options = [...listbox.querySelectorAll('[role="option"]')]
        .filter((el) => el.getClientRects().length > 0);
      const pending = options.find((option) =>
        option.getAttribute('aria-selected') !== 'true' &&
        option.getAttribute('aria-disabled') !== 'true'
      );
      if (!pending) {
        return {
          done: true,
          label: '',
          total: options.length,
        };
      }
      const label = clean(
        pending.innerText || pending.getAttribute('aria-label') || ''
      );
      pending.click();
      return { done: false, label, total: options.length };
    })()`);
    if (result.done) {
      debug(`跨主页目标已全选：共 ${result.total} 个主页`);
      const outsideSelector = await api.evaluate<string | null>(`(() => {
        const editor = [...document.querySelectorAll(
          '[contenteditable="true"][role="textbox"]'
        )].find((el) => el.getClientRects().length > 0);
        if (!editor) return null;
        editor.setAttribute('data-codex-crosspage-close', '1');
        return '[data-codex-crosspage-close="1"]';
      })()`);
      if (outsideSelector) {
        await api.action({ kind: "click", selector: outsideSelector }).catch(
          () => undefined,
        );
      }
      const listboxClosed = await api.waitForExpression(
        `![...document.querySelectorAll(
          '[role="listbox"][aria-multiselectable="true"]'
        )].some((el) => el.getClientRects().length > 0)`,
        3_000,
        "跨主页目标下拉关闭",
      ).then(() => true).catch(() => false);
      if (!listboxClosed) {
        await api.action({ kind: "press", key: "Escape" }).catch(() => undefined);
      }
      log(`跨主页目标已选择全部主页（${result.total} 个）`);
      return;
    }
    if (!result.label) {
      break;
    }
    selectedNames.push(result.label);
    await sleep(150);
  }
  throw new AppError(
    "META_CROSSPAGE_TARGET_SELECTION_INCOMPLETE",
    `跨主页目标未完成全选，已选择：${selectedNames.join(" / ") || "无"}`,
  );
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
  const stateExpression = `(() => {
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
      const dialog = dialogs.some((item) => {
        const rect = item.getBoundingClientRect();
        return rect.width > 100 && rect.height > 50 &&
          [...item.querySelectorAll('button, [role="button"], a[role="link"], a[tabindex="0"]')]
            .some((control) => {
              const controlRect = control.getBoundingClientRect();
              return controlRect.width >= 50 && controlRect.height >= 24 &&
                !control.disabled &&
                control.getAttribute('aria-disabled') !== 'true';
            });
      });
      const leftComposer =
        !location.pathname.includes('reels_composer') &&
        /^business\\.facebook\\.com$/i.test(location.hostname) &&
        document.readyState === 'complete';
      const publishing =
        /Publishing your post|Posting your reel|Your reel is being shared|Your reel across Pages is processing/i.test(
          clean(document.body?.innerText),
        );
      const completed =
        /Your reels were posted|Your reel was posted|Your post was published|Reel shared|successfully shared/i.test(
          clean(document.body?.innerText),
        );
      return { dialog, leftComposer, publishing, completed };
    })()`;
  try {
    await api.waitForExpression(
      `(() => {
        const state = ${stateExpression};
        return state.dialog || state.leftComposer;
      })()`,
      300_000,
      `跨主页 Reel 发布结果（${page.name}）`,
    );
  } catch (error) {
    throw new AppError(
      "META_CROSSPAGE_PUBLISH_UNCERTAIN",
      `跨主页 Reel 点击 Share 后 5 分钟仍未完成（${page.name}）`,
      {
        page: page.name,
        url: await api.url().catch(() => ""),
        error: (error as Error).message,
      },
    );
  }
  const state = await api.evaluate<{
    dialog: boolean;
    leftComposer: boolean;
    publishing: boolean;
    completed: boolean;
  }>(stateExpression);
  if (state.publishing) debug("已进入发布处理中，等待结果");
  if (state.dialog) return "dialog";

  if (state.leftComposer) {
    // React 可能先完成 URL 跳转，再渲染发布结果弹窗。必须再观察弹窗，
    // 否则会在 Done 出现前提前关闭标签页。
    const dialogAppeared = await api.waitForExpression(
      `(() => {
        const state = ${stateExpression};
        return state.dialog || (state.completed && !state.publishing);
      })()`,
      15_000,
      `跨主页 Reel 导航后的结果弹窗（${page.name}）`,
    ).then(() => true).catch(() => false);
    if (dialogAppeared) {
      const lateState = await api.evaluate<{
        dialog: boolean;
        completed: boolean;
      }>(stateExpression);
      if (lateState.dialog) return "dialog";
    }
  }
  return "navigation";
}

async function submitCrossPageReel(
  api: PinchTabApi,
  page: FacebookPage,
  onSubmitted?: () => Promise<void>,
): Promise<void> {
  const footerSelector =
    '[data-surface="/bizweb:reels_composer/lib:bizweb_create_reel/bizweb_create_reel:footer"]';
  const resultStateExpression = `(() => {
    const visible = (el) => {
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    };
    const dialog = [...document.querySelectorAll(
      '[role="dialog"], [role="alertdialog"], [aria-modal="true"]'
    )].some((item) =>
      visible(item) &&
      [...item.querySelectorAll('[role="button"]')].some((control) =>
        visible(control) &&
        !control.disabled &&
        control.getAttribute('aria-disabled') !== 'true'
      )
    );
    return dialog || !location.pathname.includes('reels_composer');
  })()`;

  const markFooterPrimary = (marker: string) =>
    api.evaluate<string | null>(`(() => {
      ${cssPathFunction()}
      const footer = document.querySelector(${JSON.stringify(footerSelector)});
      if (!footer) return null;
      const controls = [...footer.querySelectorAll('[role="button"]')]
        .filter((control) =>
          control.getClientRects().length > 0 &&
          !control.disabled &&
          control.getAttribute('aria-disabled') !== 'true'
        );
      const button = controls.at(-1);
      if (!button) return null;
      button.setAttribute('data-codex-footer-action', ${JSON.stringify(marker)});
      return '[data-codex-footer-action="' + ${JSON.stringify(marker)} + '"]';
    })()`);

  const clickFooterPrimary = async (
    marker: string,
    transitionExpression: string,
    label: string,
  ): Promise<void> => {
    await api.waitForExpression(
      `!!document.querySelector(${JSON.stringify(footerSelector)})`,
      120_000,
      `跨主页 Reel footer（${page.name}）`,
    );
    const selector = await markFooterPrimary(marker);
    if (!selector) {
      throw new AppError(
        "META_CROSSPAGE_ACTION_NOT_FOUND",
        `跨主页 Reel 找不到可点击的 footer 操作（${page.name}）`,
      );
    }
    const clickRequest = api
      .action({ kind: "click", selector })
      .then(() => ({ ok: true as const }))
      .catch((error: unknown) => ({ ok: false as const, error }));
    let transitioned = await api
      .waitForExpression(transitionExpression, 25_000, label)
      .then(() => true)
      .catch(() => false);
    if (!transitioned) {
      const clickResult = await clickRequest;
      if (!clickResult.ok) {
        await api.dispatchPointerClick(selector).catch(() => undefined);
      }
      transitioned = await api
        .waitForExpression(transitionExpression, 15_000, label)
        .then(() => true)
        .catch(() => false);
    }
    if (!transitioned) {
      throw new AppError(
        "META_CROSSPAGE_FOOTER_ACTION_FAILED",
        `跨主页 Reel footer 操作未生效（${page.name}）`,
      );
    }
    void clickRequest;
  };

  debug(`跨主页 Reel 点击 Next（${page.name}）`);
  await clickFooterPrimary(
    "next",
    `!document.querySelector('[contenteditable="true"][role="textbox"]')`,
    `跨主页 Reel 进入发布设置（${page.name}）`,
  );

  debug(`跨主页 Reel 点击 Share（${page.name}）`);
  await clickFooterPrimary(
    "share",
    resultStateExpression,
    `跨主页 Reel Share 生效（${page.name}）`,
  );
  log("已点击 Share，等待发布结果");

  const resultMode = await waitForCrossPagePublishResult(api, page);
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
  await onSubmitted?.();

  const doneReady = await api.waitForExpression(
    `(() => {
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      };
      const dialog = [...document.querySelectorAll(
        '[role="dialog"], [role="alertdialog"], [aria-modal="true"]'
      )].filter(visible).at(-1);
      if (!dialog) return false;
      const controls = [...dialog.querySelectorAll('[role="button"]')]
        .filter((control) =>
          visible(control) &&
          !control.disabled &&
          control.getAttribute('aria-disabled') !== 'true'
        );
      const button = controls.at(-1);
      if (controls.length < 2 || !button) return false;
      dialog.setAttribute('data-codex-publish-dialog', '1');
      button.setAttribute('data-codex-publish-done', '1');
      return true;
    })()`,
    300_000,
    `跨主页 Reel Done 按钮出现（${page.name}）`,
  ).then(() => true).catch(() => false);
  if (!doneReady) {
    warn(`发布已提交，但没有找到可点击的 Done（${page.name}）`);
    await sleep(3_000);
    return;
  }
  const doneAction = {
    doneSelector: '[data-codex-publish-done="1"]',
    dialogSelector: '[data-codex-publish-dialog="1"]',
  };

  debug(`点击跨主页 Reel Done（${page.name}）`);
  const doneClick = api
    .action({ kind: "click", selector: doneAction.doneSelector })
    .then(() => ({ ok: true as const }))
    .catch((error: unknown) => ({ ok: false as const, error }));
  let doneGone = await api.waitForExpression(
    `!(() => {
      const dialog = document.querySelector(${JSON.stringify(doneAction.dialogSelector)});
      if (!dialog) return false;
      const rect = dialog.getBoundingClientRect();
      const style = getComputedStyle(dialog);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden';
    })()`,
    8_000,
    `跨主页 Reel Done 弹窗关闭（${page.name}）`,
  ).then(() => true).catch(() => false);
  if (!doneGone) {
    await doneClick;
    await api.dispatchPointerClick(doneAction.doneSelector).catch(() => undefined);
    doneGone = await api.waitForExpression(
      `!(() => {
        const dialog = document.querySelector(${JSON.stringify(doneAction.dialogSelector)});
        if (!dialog) return false;
        const rect = dialog.getBoundingClientRect();
        const style = getComputedStyle(dialog);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      })()`,
      8_000,
      `跨主页 Reel Done 弹窗关闭（${page.name}）`,
    ).then(() => true).catch(() => false);
  }
  if (!doneGone) {
    await api.clickCenter(doneAction.doneSelector, 0, true).catch(() => undefined);
    doneGone = await api.waitForExpression(
      `!(() => {
        const dialog = document.querySelector(${JSON.stringify(doneAction.dialogSelector)});
        if (!dialog) return false;
        const rect = dialog.getBoundingClientRect();
        const style = getComputedStyle(dialog);
        return rect.width > 1 && rect.height > 1 &&
          style.display !== 'none' && style.visibility !== 'hidden';
      })()`,
      8_000,
      `跨主页 Reel Done 弹窗关闭（${page.name}）`,
    ).then(() => true).catch(() => false);
  }
  if (doneGone) {
    log("已点击 Done，发布弹窗已关闭");
  } else {
    warn(`发布已提交，Done 弹窗未关闭，继续关闭发布标签页（${page.name}）`);
  }

  // Facebook 需要短暂时间完成弹窗退出和发布状态同步，之后再关闭标签页。
  await sleep(3_000);
  debug(`跨主页 Reel 发布成功：${page.name}`);
}

type FacebookCopyrightState = "checking" | "passed" | "failed" | "unknown";

async function inspectFacebookCopyrightState(
  api: PinchTabApi,
): Promise<FacebookCopyrightState> {
  return api.evaluate<FacebookCopyrightState>(`(() => {
    const clean = (value) => String(value || '').replace(/\\s+/g, ' ').trim();
    const visible = (el) => {
      if (!el) return false;
      const rect = el.getBoundingClientRect();
      const style = getComputedStyle(el);
      return rect.width > 1 && rect.height > 1 &&
        style.display !== 'none' && style.visibility !== 'hidden' &&
        Number(style.opacity || 1) > 0.05;
    };
    const composer = document.querySelector('[data-surface="/bizweb:reels_composer"]');
    const preview = [...document.querySelectorAll(
      '[data-surface$="lib:bizweb_create_reel:preview"]'
    )].find((el) =>
      visible(el) ||
      [...el.querySelectorAll('span, div, svg')].some(visible)
    );
    const scope = preview || composer;
    if (!scope) return 'unknown';
    const text = clean(scope.innerText || scope.textContent);
    const activeProgress = [...scope.querySelectorAll(
      '[role="progressbar"], [aria-busy="true"]'
    )].some(visible);
    const checking =
      /Checking for copyrighted content|Checking copyright|Vérification des droits d'auteur|版权检查中|正在检查版权/i.test(text) ||
      activeProgress;
    if (checking) return 'checking';

    const warningIcon = [...scope.querySelectorAll('svg path')].find((path) => {
      const icon = path.closest('svg');
      return visible(icon) &&
        String(path.getAttribute('d') || '').startsWith('M6.705 1.217');
    });
    if (warningIcon) return 'failed';

    const failedText =
      /Your reel may be blocked|reel may be blocked|found copyrighted content|detected copyrighted content/i.test(text);
    if (failedText) return 'failed';

    const passed =
      /Your video is safe to publish|No copyright issues were found|Aucun problème de droits d'auteur|视频可安全发布|未发现版权问题|版权检查通过/i.test(text);
    if (passed) return 'passed';
    return 'unknown';
  })()`);
}

async function waitForFacebookCopyrightResult(
  api: PinchTabApi,
  page: FacebookPage,
): Promise<"passed" | "failed"> {
  const startedAt = Date.now();
  const deadline = startedAt + 600_000;
  let unknownSince = 0;
  let candidate: FacebookCopyrightState = "unknown";
  let candidateSince = startedAt;
  while (Date.now() < deadline) {
    const state = await inspectFacebookCopyrightState(api);
    const now = Date.now();
    if (state !== candidate) {
      candidate = state;
      candidateSince = now;
    }
    if (state === "checking") {
      unknownSince = 0;
    } else if (state === "unknown") {
      unknownSince ||= now;
      if (now - unknownSince >= 90_000) {
        throw new AppError(
          "FACEBOOK_COPYRIGHT_STATE_UNKNOWN",
          `Facebook 版权状态 90 秒内无法识别（${page.name}）`,
        );
      }
    } else if (state === "failed" && now - candidateSince >= 3_000) {
      throw new AppError(
        "FACEBOOK_COPYRIGHT_REJECTED",
        `Facebook 版权检测未通过（${page.name}）`,
      );
    } else if (state === "passed" && now - candidateSince >= 2_000) {
      return "passed";
    }
    await sleep(500);
  }
  throw new AppError(
    "FACEBOOK_COPYRIGHT_STATE_TIMEOUT",
    `Facebook 版权检测 10 分钟仍未得到结果（${page.name}）`,
  );
}

interface CrossPagePublishContext {
  businessUrl?: string;
}

async function publishCrossPageItem(
  pageApi: PinchTabApi,
  account: FacebookAccount,
  targetPages: FacebookPage[],
  item: FacebookPublishingBatchItem,
  options: CliOptions,
  context: CrossPagePublishContext,
  onSubmitted?: () => Promise<void>,
): Promise<void> {
  const primaryPage = targetPages[0];
  let suiteApi: PinchTabApi;
  let businessUrl = "";
  try {
    const cachedComposerUrl = account.reelsComposerUrls?.[primaryPage.id];
    if (!cachedComposerUrl) {
      throw new AppError(
        "META_CROSSPAGE_COMPOSER_URL_NOT_CACHED",
        `主页 ${primaryPage.name} 尚未缓存 composer URL`,
      );
    }
    suiteApi = await openDirectCrossPageReelsComposer(
      pageApi,
      primaryPage,
      cachedComposerUrl,
    );
    debug(`已直连跨主页 Reel 编辑器：${primaryPage.name}`);
  } catch (error) {
    warn(
      `跨主页 Reel composer 未缓存，解析主页 Business Suite 地址：${primaryPage.name}（${
        (error as Error).message
      }）`,
    );
    try {
      businessUrl = await getMetaBusinessSuiteUrlFromPageDirect(
        pageApi,
        primaryPage,
      );
      const assetId = new URL(businessUrl).searchParams.get("asset_id");
      if (!assetId) {
        throw new AppError(
          "META_CROSSPAGE_ASSET_ID_NOT_FOUND",
          `主页 ${primaryPage.name} 的 Business Suite 链接缺少 asset_id`,
        );
      }
      const composerUrl = directCrossPageReelsComposerUrl(assetId);
      suiteApi = await openDirectCrossPageReelsComposer(
        pageApi,
        primaryPage,
        composerUrl,
      );
      context.businessUrl = businessUrl;
      if (primaryPage.id) {
        account.reelsComposerUrls ||= {};
        account.reelsComposerUrls[primaryPage.id] = composerUrl;
        await saveFacebookReelsComposerUrl(
          ACCOUNTS_PATH,
          account.username,
          primaryPage.id,
          composerUrl,
        );
        debug(`已缓存主页 composer URL：${primaryPage.name}`);
      }
    } catch (resolveError) {
      warn(
        `主页 Business Suite 地址解析失败，回退头像菜单位置：${primaryPage.name}（${
          (resolveError as Error).message
        }）`,
      );
      ({ suiteApi, businessUrl } = await openBusinessSuiteHomeForPage(
        pageApi,
        primaryPage,
      ));
      context.businessUrl = businessUrl;
      await openCrossPageReelsComposer(suiteApi, businessUrl);
    }
  }
  let closeComposer = false;
  try {
    await selectCrossPageTargets(suiteApi, targetPages.map((page) => page.name));
    await dismissCrossPageOverlays(suiteApi);
    await suiteApi.waitForExpression(
      `[...document.querySelectorAll('button, [role="button"]')].some((el) => {
        const iconPath = el.querySelector('svg path');
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return iconPath &&
          String(iconPath.getAttribute('d') || '').startsWith('M3.613 1.176') &&
          rect.width >= 20 && rect.height >= 24 &&
          style.display !== 'none' && style.visibility !== 'hidden' &&
          !el.disabled && el.getAttribute('aria-disabled') !== 'true';
      })`,
      30_000,
      `跨主页 Reel Add Video 可点击（${primaryPage.name}）`,
    );
    const addVideoSelector = await suiteApi.evaluate<string | null>(`(() => {
      ${cssPathFunction()}
      const visible = (el) => {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        return rect.width >= 20 && rect.height >= 24 &&
          style.display !== 'none' && style.visibility !== 'hidden' &&
          !el.disabled && el.getAttribute('aria-disabled') !== 'true';
      };
      const button = [...document.querySelectorAll('button, [role="button"]')]
        .find((el) => {
          const iconPath = el.querySelector('svg path');
          return visible(el) &&
            iconPath &&
            String(iconPath.getAttribute('d') || '').startsWith('M3.613 1.176');
        });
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
        const footer = document.querySelector(
          '[data-surface="/bizweb:reels_composer/lib:bizweb_create_reel/bizweb_create_reel:footer"]'
        );
        if (!footer) return false;
        const buttons = [...footer.querySelectorAll('[role="button"]')]
          .filter((button) => button.getClientRects().length > 0);
        const primary = buttons.at(-1);
        return buttons.length >= 2 &&
          !!primary &&
          !primary.disabled &&
          primary.getAttribute('aria-disabled') !== 'true';
      })()`,
      900_000,
      "跨主页 Reel 视频上传完成",
    );
    log("视频上传完成，等待版权检测");
    await waitForFacebookCopyrightResult(suiteApi, primaryPage);
    log("版权检测已通过");
    await fillBulkUploadDescription(
      suiteApi,
      0,
      facebookReelDescription(item.selection),
    );
    log("视频描述已填写");
    await submitCrossPageReel(suiteApi, primaryPage, onSubmitted);
    closeComposer = true;
  } catch (error) {
    if (isFacebookCopyrightRejected(error)) {
      closeComposer = true;
      debug(`版权检测失败，关闭 composer 标签：${primaryPage.name}`);
    }
    throw error;
  } finally {
    if (closeComposer) await suiteApi.close().catch(() => undefined);
  }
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
    await api.focusControl(state.selector);
    await api.action({ kind: "press", key: "ctrl+a" }).catch(() => undefined);
    await api.insertTextViaCdp(description);
    const written = await api.waitForExpression(
      `(() => {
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
        const actual = String(editor?.innerText || editor?.value || '')
          .normalize('NFKC')
          .toLocaleLowerCase('en-US')
          .replace(/\\s+/g, ' ')
          .trim();
        const expected = ${JSON.stringify(normalizedTitle(description))};
        return !!editor && actual.includes(expected);
      })()`,
      5_000,
      `Bulk upload 第 ${index + 1} 条描述写入`,
    ).then(() => true).catch(() => false);
    if (written) return;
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

    const discovered = await discoverFacebookPages(api, options).catch((error) => {
      throw new AppError(
        "FACEBOOK_PAGES_DISCOVERY_FAILED",
        `读取 Facebook 实际主页列表失败，已停止预检：${(error as Error).message}`,
      );
    });
    log(
      `Facebook 实际主页检查：${discovered.length}/${pageTargetCount}（账号 ${account.username}）`,
    );
    const pagesCache = (await fileExists(FACEBOOK_PAGES_CACHE_PATH))
      ? await readJson<Record<string, FacebookPage[]>>(FACEBOOK_PAGES_CACHE_PATH).catch(
          () => ({} as Record<string, FacebookPage[]>),
        )
      : {};
    if (discovered.length > 0) {
      pagesCache[account.username] = discovered;
      await writeJsonAtomic(FACEBOOK_PAGES_CACHE_PATH, pagesCache);
    }
    if (discovered.length === 0) {
      const emptyStateConfirmed = await api.evaluate<boolean>(`(() => {
        const visible = (el) => {
          const rect = el.getBoundingClientRect();
          const style = getComputedStyle(el);
          return rect.width > 1 && rect.height > 1 &&
            style.display !== 'none' && style.visibility !== 'hidden';
        };
        const clean = (value) => (value || '').replace(/\\s+/g, ' ').trim();
        const main = document.querySelector('[role="main"]');
        const hasMain = !!main && visible(main);
        const hasPageLink = [...document.querySelectorAll('a[href]')].some((el) => {
          const href = el.href || '';
          return /\\/profile\\.php\\?id=\\d+/i.test(href) ||
            /\\/pages\\/(?!create\\/?$|creation\\/?$)[^/]+\\/?$/i.test(
              new URL(href, location.href).pathname,
            );
        });
        const loading = [
          ...document.querySelectorAll(
            '[aria-busy="true"], [role="progressbar"]',
          ),
        ].some(visible);
        return hasMain && !hasPageLink && !loading;
      })()`).catch(() => false);
      if (!emptyStateConfirmed) {
        throw new AppError(
          "FACEBOOK_PAGES_DISCOVERY_EMPTY",
          "Facebook 主页发现结果为 0，且无法确认是空账号。为避免重复创建，已停止补建；请检查 Pages 页面后重试。",
        );
      }
      log("已确认 Facebook 新版 Pages 空列表，继续创建缺失的主页");
      pagesCache[account.username] = [];
      await writeJsonAtomic(FACEBOOK_PAGES_CACHE_PATH, pagesCache);
    }
    const pages = await ensureFiveDramaFacebookPages(
      api,
      discovered,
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
): Promise<{
  publishedTitles: string[];
  copyrightSkippedTitles: string[];
}> {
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
  let humanVerificationTimedOut = false;
  const failures: Array<Record<string, unknown>> = [];
  const publishedTitles = new Set<string>();
  const copyrightSkippedTitles = new Set<string>();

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
      const crossPageContexts = new Map<string, CrossPagePublishContext>();
      for (const [itemIndex, item] of pendingItems.entries()) {
        const targetPages = pages;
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
          const primaryPage = targetPages[0];
          const contextKey = primaryPage.id || primaryPage.url;
          const crossPageContext =
            crossPageContexts.get(contextKey) || ({} satisfies CrossPagePublishContext);
          crossPageContexts.set(contextKey, crossPageContext);
          await publishCrossPageItem(
            pageApi,
            account,
            targetPages,
            item,
            options,
            crossPageContext,
            markSubmitted,
          );
          await markSubmitted();
          log(
            `视频完成 ${itemIndex + 1}/${pendingItems.length}：${item.selection.title}`,
          );
          publishedTitles.add(item.selection.title);
        } catch (error) {
          const crossPageUncertain =
            error instanceof AppError &&
            error.code === "META_CROSSPAGE_PUBLISH_UNCERTAIN";
          if (isFacebookCopyrightRejected(error)) {
            copyrightSkippedTitles.add(item.selection.title);
            warn(
              `版权检测未通过，跳过视频：${item.selection.title}`,
            );
            continue;
          }
          completed = false;
          if (isFacebookHumanVerificationTimeout(error)) {
            humanVerificationTimedOut = true;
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
          if (isFacebookHumanVerificationTimeout(error)) break;
        }
        await jitter(options, 1.5);
      }
    } catch (error) {
      completed = false;
      if (isFacebookCopyrightRejected(error)) throw error;
      if (isFacebookHumanVerificationTimeout(error)) {
        humanVerificationTimedOut = true;
        await saveFacebookNeedVerify(ACCOUNTS_PATH, account.username, true).catch(
          (updateError) => {
            warn(
              `标记账号需要人工校验失败 ${account.username}：${(updateError as Error).message}`,
            );
          },
        );
        warn(
          `账号 ${account.username} 人工校验超时，已标记 needVerify=true，将关闭当前浏览器现场`,
        );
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
      if (isFacebookHumanVerificationTimeout(error)) break;
    }
    await jitter(options, 3);
  }

  if (!completed) {
    if (humanVerificationTimedOut) {
      throw new AppError(
        "FACEBOOK_HUMAN_VERIFICATION_TIMEOUT",
        `Facebook 人工校验超过 ${FACEBOOK_HUMAN_VERIFICATION_TIMEOUT_SECONDS} 秒未完成`,
        failures,
      );
    }
    throw new AppError(
      "FACEBOOK_PUBLISH_INCOMPLETE",
      "至少一个主页发布失败，未把短剧写入 published.json。成功主页已写入 publish-state.json，可安全重跑。",
      failures,
    );
  }

  if (appendPublished) {
    for (const title of publishedTitles) {
      await appendPublishedTitle(title);
    }
    log(
      `全部主页批量发布完成，已写入 published.json：${
        [...publishedTitles].join(" / ") || "无"
      }`,
    );
  }
  return {
    publishedTitles: [...publishedTitles],
    copyrightSkippedTitles: [...copyrightSkippedTitles],
  };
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

async function waitForManualFacebookProfileClose(
  manager: PinchTabApi,
  profile: ProfileSummary,
  username: string,
): Promise<void> {
  log(
    `已保留账号 ${username} 的失败现场。请检查或手动关闭 Chrome；检测到浏览器关闭后脚本才继续退出。`,
  );
  for (;;) {
    const instance = await manager
      .request<InstanceSummary>(
        `/profiles/${encodeURIComponent(profile.id)}/instance`,
        { timeoutMs: 5_000, retries: 0 },
      )
      .catch(() => undefined);
    const status = String(instance?.status || "").toLocaleLowerCase();
    if (!instance?.port || ["stopped", "exited", "error"].includes(status)) {
      log(`检测到账号 ${username} 的 Chrome 已关闭`);
      return;
    }
    await sleep(2_000);
  }
}

async function waitForManualPinchTabInstancesClose(manager: PinchTabApi): Promise<void> {
  let announced = false;
  for (;;) {
    const instances = await manager
      .request<InstanceSummary[]>("/instances", { timeoutMs: 5_000, retries: 0 })
      .catch(() => []);
    const active = instances.filter((instance) => {
      const status = String(instance.status || "").toLocaleLowerCase();
      return !!instance.port && !["stopped", "exited", "error"].includes(status);
    });
    if (active.length === 0) return;
    if (!announced) {
      announced = true;
      log("已保留失败现场，请检查或手动关闭当前 Chrome；关闭后脚本才会继续退出。");
    }
    await sleep(2_000);
  }
}

async function runFacebookAccountsSequentially(
  config: LoadedConfig,
  runtime: PinchTabRuntime,
  manager: PinchTabApi,
  profileManager: ProfileManager,
  accounts: FacebookAccount[],
  batch: FacebookPublishingBatchItem[],
  options: CliOptions,
): Promise<Array<{
  username: string;
  success: boolean;
  error?: string;
  humanVerificationTimeout?: boolean;
  copyrightRejected?: boolean;
  requiresVerification?: boolean;
  publishedTitles?: string[];
  copyrightSkippedTitles?: string[];
}>> {
  const results: Array<{
    username: string;
    success: boolean;
    error?: string;
    humanVerificationTimeout?: boolean;
    copyrightRejected?: boolean;
    requiresVerification?: boolean;
    publishedTitles?: string[];
    copyrightSkippedTitles?: string[];
  }> = [];
  const publishState = await loadPublishState();
  const pagesCache = (await fileExists(FACEBOOK_PAGES_CACHE_PATH))
    ? await readJson<Record<string, FacebookPage[]>>(FACEBOOK_PAGES_CACHE_PATH).catch(
        () => ({} as Record<string, FacebookPage[]>),
      )
    : {};
  for (const [accountIndex, account] of accounts.entries()) {
    setLogContext(account.username);
    const accountBatch = batch;
    const cachedPages = pagesCache[account.username] || [];
    const accountBatchComplete =
      cachedPages.length > 0 &&
      accountBatch.every((item) =>
        cachedPages.every(
          (page) =>
            !!publishState.published[
              publishKey(item.selection.title, account.username, page.id)
            ],
        ),
      );
    if (accountBatchComplete) {
      log(`账号 ${account.username} 本批次已全部发布，跳过浏览器和主页检查`);
      results.push({ username: account.username, success: true });
      continue;
    }
    section(
      `账号 ${accountIndex + 1}/${accounts.length} 开始`,
    );
    let profile: ProfileSummary | undefined;
    let preserveScene = false;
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
      const publishResult = await runFacebookPublishing(
        runtime,
        manager,
        profileManager,
        singleAccounts,
        config.homepages,
        prepared,
        accountBatch,
        options,
        account.username,
        false,
      );
      const date = currentShanghaiDate();
      if (publishResult.publishedTitles.length > 0) {
        await saveFacebookPublishedDate(ACCOUNTS_PATH, account.username, date);
        log(
          `账号 ${account.username} 发布完成（${date}）：成功 ${publishResult.publishedTitles.length} 个，版权跳过 ${publishResult.copyrightSkippedTitles.length} 个`,
        );
      } else {
        log(
          `账号 ${account.username} 本次没有成功发布的视频：版权跳过 ${publishResult.copyrightSkippedTitles.length} 个`,
        );
      }
      results.push({
        username: account.username,
        success: true,
        publishedTitles: publishResult.publishedTitles,
        copyrightSkippedTitles: publishResult.copyrightSkippedTitles,
      });
    } catch (error) {
      const humanVerificationTimeout = isFacebookHumanVerificationTimeout(error);
      const copyrightRejected = isFacebookCopyrightRejected(error);
      const requiresVerification = humanVerificationTimeout;
      if (requiresVerification) {
        await saveFacebookNeedVerify(ACCOUNTS_PATH, account.username, true).catch(
          (updateError) => {
            warn(
              `标记账号需要人工校验失败 ${account.username}：${(updateError as Error).message}`,
            );
          },
        );
        warn(
          `账号 ${account.username} 人工校验超时，已标记 needVerify=true 并关闭当前浏览器现场`,
        );
      } else if (copyrightRejected) {
        warn(
          `账号 ${account.username} 的版权错误未在视频级处理，关闭 profile 并继续下一个账号`,
        );
      }
      const message = (error as Error).message;
      warn(`Facebook 账号发布失败 ${account.username}：${message}`);
      results.push({
        username: account.username,
        success: false,
        error: message,
        humanVerificationTimeout,
        copyrightRejected,
        requiresVerification,
      });
      preserveScene = !requiresVerification && !copyrightRejected;
    } finally {
      if (profile && !preserveScene) {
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
    if (preserveScene && profile) {
      await waitForManualFacebookProfileClose(manager, profile, account.username);
      break;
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
  let preserveFailureScene = false;
  const stopSourceProfile = async (): Promise<void> => {
    if (!profileManager || !sourceProfile || sourceProfileStopped) return;
    sourceProfileStopped = true;
    await profileManager.stopProfile(sourceProfile);
    serviceApi = undefined;
    debug(`素材采集 profile 已停止：${sourceProfile.name || sourceProfile.id}`);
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
    const cacheReuse =
      testTitle || testTitles.length
        ? { resources: [], hasUsableToday: false }
        : await reusableSourceResources(
            sourceCache,
            config.published,
            config.automation.dramaSelectionCount,
            config.automation.videosPerDrama,
          );
    const cachedResources = cacheReuse.resources;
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
    if (needsSourceBrowser && cacheReuse.hasUsableToday) {
      log(
        cachedResources.length > 0
          ? `当天缓存不足 ${config.automation.dramaSelectionCount} 部，继续从王牌智媒补选新短剧`
          : "当天缓存短剧均已发布，继续从王牌智媒筛选新短剧",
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
        "Shared profile for short-drama source collection",
        cleanText(storedSourceProfile?.profileId) || undefined,
      );
      sourceProfile = serviceProfile;
      sourceProfileStopped = false;
      await writeJsonAtomic(SOURCE_PROFILE_PATH, {
        profileId: serviceProfile.id,
        profileName: serviceProfile.name || serviceProfileName,
        updatedAt: new Date().toISOString(),
      } satisfies SourceProfileBinding);
      debug(`素材采集 PinchTab profile：${serviceProfile.id}`);
      serviceApi = await profileManager.startProfile(serviceProfile);
    }

    const targetDramaCount = config.automation.dramaSelectionCount;
    const videosPerDrama = config.automation.videosPerDrama;
    if (testTitle || testTitles.length) {
      warn("已设置 BigSpy 测试标题：跳过王牌智媒，仅测试 BigSpy");
      selections = [...(testTitle ? [testTitle] : []), ...testTitles].map((title) => ({
        title,
        promotionText: "Test promotion copy",
        promotionLink: "",
        detailUrl: "",
      }));
      creativeByTitle.clear();
      if (!serviceApi) {
        throw new AppError("SOURCE_BROWSER_NOT_READY", "BigSpy 浏览器未就绪");
      }
      const bigSpyTab = serviceApi;
      let testCollectionCompleted = false;
      try {
        await ensureBigSpyLogin(bigSpyTab, config.accounts.bigspy, options);
        for (const [index, selection] of selections.entries()) {
          log(`BigSpy 测试 ${index + 1}/${selections.length}：${selection.title}`);
          try {
            const downloaded = await downloadPopularityCreatives(
              bigSpyTab,
              selection,
              options,
              videosPerDrama,
            );
            if (downloaded.length !== videosPerDrama) {
              throw new AppError(
                "BIGSPY_INSUFFICIENT_CREATIVES",
                `BigSpy 测试短剧“${selection.title}”没有足够素材`,
              );
            }
            creativeByTitle.set(normalizedTitle(selection.title), downloaded);
          } catch (error) {
            warn(
              `BigSpy 测试素材失败，继续下一个：${selection.title}（${(error as Error).message}）`,
            );
            await bigSpyTab.navigate(BIGSPY_AD_LIBRARY_URL).catch(() => undefined);
          }
        }
        testCollectionCompleted = true;
      } finally {
        if (testCollectionCompleted) {
          await bigSpyTab.close();
        } else {
          debug("BigSpy 测试采集异常，保留当前 tab");
        }
      }
    } else if (needsSourceBrowser && selections.length < targetDramaCount) {
      if (!serviceApi) {
        throw new AppError("SOURCE_BROWSER_NOT_READY", "王牌智媒浏览器未就绪");
      }
      if (videosPerDrama !== 1) {
        throw new AppError(
          "WANG_FIRST_EPISODE_SINGLE_ONLY",
          `从王牌下载第一集时 videosPerDrama 必须为 1，当前为 ${videosPerDrama}`,
        );
      }

      // 王牌详情页默认播放第一集，直接读取 video 的 MP4 地址下载。
      const wangTab = serviceApi;
      let sourceCollectionCompleted = false;
      try {
        const blockedTitles = new Set(
          selections.map((selection) => normalizedTitle(selection.title)),
        );
        let candidateIndex = 0;

        while (selections.length < targetDramaCount) {
          let candidate: DramaSelection;
          try {
            const selected = await selectUnpublishedDramas(
              wangTab,
              config.published,
              options,
              1,
              [...blockedTitles],
            );
            candidate = selected[0];
          } catch (error) {
            if (
              selections.length > 0 &&
              error instanceof AppError &&
              ["ALL_DRAMAS_PUBLISHED", "DRAMA_PAGE_LIMIT"].includes(error.code)
            ) {
              warn(`王牌智媒没有补足目标数量，使用已确认素材：${error.message}`);
              break;
            }
            throw error;
          }
          if (!candidate) break;

          candidateIndex++;
          const candidateKey = normalizedTitle(candidate.title);
          if (blockedTitles.has(candidateKey)) continue;
          blockedTitles.add(candidateKey);
          log(
            `王牌候选 ${candidateIndex}，下载第一集 ${selections.length + 1}/${targetDramaCount}：${candidate.title}`,
          );

          let candidateAccepted = false;
          try {
            const filePath = creativeFilePaths(candidate.title, 1)[0];
            let downloaded = await existingCreativesForSelection(candidate, 1);
            if (downloaded.length === 0) {
              const videoUrl = await extractWangFirstEpisodeVideoUrl(wangTab);
              await wangTab.download(videoUrl, filePath);
              downloaded = [{
                title: candidate.title,
                popularity: 0,
                videoUrl,
                filePath,
                detailUrl: candidate.detailUrl,
              }];
            } else {
              debug(`复用已下载的王牌第一集：${candidate.title}`);
            }
            const verified = await existingCreativesForSelection(
              candidate,
              1,
              downloaded,
            );
            if (verified.length !== 1) {
              throw new AppError(
                "WANG_FIRST_EPISODE_INCOMPLETE",
                `王牌第一集下载文件未完整落盘：${candidate.title}`,
              );
            }
            selections.push(candidate);
            creativeByTitle.set(candidateKey, verified);
            await saveSourceResourceCache(
              sourceCache,
              selections.map((selection) => ({
                selection,
                creatives:
                  creativeByTitle.get(normalizedTitle(selection.title)) || [],
              })),
              1,
            );
            log(
              `素材已确认 ${selections.length}/${targetDramaCount}：${candidate.title}`,
            );
            candidateAccepted = true;
          } catch (error) {
            const message = (error as Error).message;
            warn(`王牌第一集下载失败，返回任务中心继续：${candidate.title}（${message}）`);
            await returnToWangTaskCenter(wangTab).catch(() => undefined);
            continue;
          }
          if (candidateAccepted && selections.length < targetDramaCount) {
            await returnToWangTaskCenter(wangTab);
          }
        }
        sourceCollectionCompleted = true;
      } finally {
        if (sourceCollectionCompleted) {
          await wangTab.close().catch(() => undefined);
        } else {
          debug("王牌智媒采集异常，保留当前标签页");
        }
      }
    }

    if (!(testTitle || testTitles.length)) {
      await saveSourceResourceCache(
        sourceCache,
        selections.map((selection) => ({
          selection,
          creatives: creativeByTitle.get(normalizedTitle(selection.title)) || [],
        })),
        videosPerDrama,
      );
      debug(`王牌智媒有效资源缓存已更新：${SOURCE_RESOURCE_CACHE_PATH}`);
      if (selections.length === 0) {
        log("本次没有确认到包含实际视频的可用素材");
      }
      if (needsSourceBrowser && selections.length < targetDramaCount) {
        warn(
          `有效素材未达到目标数量：${selections.length}/${targetDramaCount}，仅继续处理已确认素材`,
        );
      }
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
      const scriptFailures = failedAccounts.filter(
        (item) => !item.requiresVerification,
      );
      if (scriptFailures.length === 0) {
        const humanVerificationFailure = failedAccounts.some(
          (item) => item.humanVerificationTimeout,
        );
        throw new AppError(
          humanVerificationFailure
            ? "FACEBOOK_HUMAN_VERIFICATION_TIMEOUT"
            : "FACEBOOK_ACCOUNTS_NEED_VERIFICATION",
          humanVerificationFailure
            ? `Facebook 人工校验超过 ${FACEBOOK_HUMAN_VERIFICATION_TIMEOUT_SECONDS} 秒未完成，相关账号已标记 needVerify=true`
            : "版权检测未通过的账号已标记 needVerify=true，profiles 已关闭",
          failedAccounts,
        );
      }
      throw new AppError(
        "FACEBOOK_ACCOUNTS_INCOMPLETE",
        "至少一个 Facebook 账号发布失败，未写入 published.json",
        failedAccounts,
      );
    }
    const completedTitles = [
      ...new Set(
        accountResults.flatMap((item) => item.publishedTitles || []),
      ),
    ];
    for (const title of completedTitles) {
      await appendPublishedTitle(title);
    }
    const skippedTitles = [
      ...new Set(
        accountResults.flatMap((item) => item.copyrightSkippedTitles || []),
      ),
    ];
    section(
      `发布完成：${accountResults.length} 个账号，${completedTitles.length} 个视频${
        skippedTitles.length > 0
          ? `；版权跳过 ${skippedTitles.length} 个：${skippedTitles.join(" / ")}`
          : ""
      }`,
    );
  } catch (error) {
    preserveFailureScene = !isFacebookHumanVerificationTimeout(error);
    reportFailureDiagnostic(error);
    throw error;
  } finally {
    if (preserveFailureScene) {
      if (manager) await waitForManualPinchTabInstancesClose(manager);
    } else {
      await stopSourceProfile();
    }
    await runtime.stop();
  }
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main().catch((error: unknown) => {
    reportFailureDiagnostic(error);
    process.exitCode = 1;
  });
}
