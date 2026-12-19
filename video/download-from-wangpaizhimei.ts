import { createReadStream, createWriteStream } from "node:fs";
import { constants as fsConstants } from "node:fs";
import {
  access,
  mkdir,
  readFile,
  readdir,
  rename,
  stat,
  unlink,
  writeFile,
} from "node:fs/promises";
import path from "node:path";
import { Readable, Transform } from "node:stream";
import { pipeline } from "node:stream/promises";
import { fileURLToPath } from "node:url";

const DEFAULT_CHUNK_SIZE = 16 * 1024 * 1024;
const DEFAULT_CONCURRENCY = 6;
const DEFAULT_CHUNK_RETRIES = 4;
const MODULE_DIR = path.dirname(fileURLToPath(import.meta.url));
const DEFAULT_TEMP_DIR = path.join(MODULE_DIR, "wangpaizhimei");
const VIDEO_REQUEST_HEADERS = {
  Accept: "video/mp4,video/*;q=0.9,*/*;q=0.5",
  "User-Agent":
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/158.0.0.0 Safari/537.36",
};

export interface VideoDownloadOptions {
  fallbackDownload?: (url: string, filePath: string) => Promise<void>;
  log?: (message: string) => void;
  debug?: (message: string) => void;
  warn?: (message: string) => void;
  chunkSize?: number;
  concurrency?: number;
  chunkRetries?: number;
  tempDir?: string;
}

export interface WangpaizhimeiPageApi {
  waitForExpression(
    expression: string,
    timeoutMs: number,
    label: string,
  ): Promise<unknown>;
  evaluate<T>(expression: string): Promise<T>;
}

export class WangpaizhimeiDownloadError extends Error {
  readonly code: string;

  constructor(code: string, message: string) {
    super(message);
    this.name = "WangpaizhimeiDownloadError";
    this.code = code;
  }
}

function downloadSettings(options: VideoDownloadOptions) {
  return {
    chunkSize: Math.max(1, options.chunkSize || DEFAULT_CHUNK_SIZE),
    concurrency: Math.max(1, options.concurrency || DEFAULT_CONCURRENCY),
    chunkRetries: Math.max(1, options.chunkRetries || DEFAULT_CHUNK_RETRIES),
  };
}

async function fileExists(filePath: string): Promise<boolean> {
  try {
    await access(filePath, fsConstants.F_OK);
    return true;
  } catch {
    return false;
  }
}

async function readJson<T>(filePath: string): Promise<T> {
  return JSON.parse(await readFile(filePath, "utf8")) as T;
}

async function writeJsonAtomic(filePath: string, value: unknown): Promise<void> {
  await mkdir(path.dirname(filePath), { recursive: true });
  const temporary = `${filePath}.${process.pid}.${Date.now()}.tmp`;
  await writeFile(temporary, `${JSON.stringify(value, null, 2)}\n`, "utf8");
  await rename(temporary, filePath);
}

async function probeVideoRangeSupport(url: string): Promise<number | null> {
  try {
    const response = await fetch(url, {
      headers: {
        ...VIDEO_REQUEST_HEADERS,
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

async function cleanupVideoDownloadParts(temporary: string): Promise<void> {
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

async function downloadVideoRangeChunk(
  url: string,
  chunkPath: string,
  start: number,
  end: number,
  options: VideoDownloadOptions,
): Promise<void> {
  const expectedSize = end - start + 1;
  const { chunkRetries } = downloadSettings(options);
  let lastError: unknown;
  for (let attempt = 0; attempt < chunkRetries; attempt++) {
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
          ...VIDEO_REQUEST_HEADERS,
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

async function downloadVideoInParallel(
  url: string,
  temporary: string,
  totalSize: number,
  options: VideoDownloadOptions,
): Promise<void> {
  const { chunkSize, concurrency } = downloadSettings(options);
  const chunkCount = Math.ceil(totalSize / chunkSize);
  const chunkPaths = Array.from({ length: chunkCount }, (_, index) =>
    `${temporary}.chunk-${String(index).padStart(4, "0")}`,
  );
  let nextIndex = 0;
  let completed = 0;
  options.log?.(
    `视频并行下载：${(totalSize / 1024 / 1024).toFixed(1)} MB，${chunkCount} 个分片，并发 ${concurrency}`,
  );
  const worker = async (): Promise<void> => {
    for (;;) {
      const index = nextIndex++;
      if (index >= chunkCount) return;
      const start = index * chunkSize;
      const end = Math.min(totalSize - 1, start + chunkSize - 1);
      await downloadVideoRangeChunk(url, chunkPaths[index], start, end, options);
      completed++;
      options.debug?.(`视频分片完成 ${completed}/${chunkCount}`);
    }
  };
  await Promise.all(
    Array.from({ length: Math.min(concurrency, chunkCount) }, worker),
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
  options.log?.(`视频下载完成：${(totalSize / 1024 / 1024).toFixed(1)} MB`);
}

export async function downloadVideoFromWangpaizhimei(
  url: string,
  filePath: string,
  options: VideoDownloadOptions = {},
): Promise<void> {
  await mkdir(path.dirname(filePath), { recursive: true });
  const { chunkSize } = downloadSettings(options);
  const tempDir = path.resolve(options.tempDir || DEFAULT_TEMP_DIR);
  await mkdir(tempDir, { recursive: true });
  const temporary = path.join(tempDir, `${path.basename(filePath)}.part`);
  const metadataPath = `${temporary}.json`;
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
        await cleanupVideoDownloadParts(temporary);
        offset = 0;
      } else if (
        metadata.mode === "parallel" &&
        Number.isSafeInteger(metadata.totalSize) &&
        Number(metadata.totalSize) > 0 &&
        metadata.chunkSize === chunkSize
      ) {
        await downloadVideoInParallel(
          url,
          temporary,
          Number(metadata.totalSize),
          options,
        );
        await rename(temporary, filePath);
        await unlink(metadataPath).catch(() => undefined);
        return;
      } else {
        offset = (await stat(temporary)).size;
      }
      options.debug?.(
        `发现临时视频文件，从 ${(offset / 1024 / 1024).toFixed(1)} MB 处续传`,
      );
    } catch {
      offset = 0;
      if (await fileExists(temporary)) {
        await unlink(temporary).catch(() => undefined);
      }
    }

    if (offset === 0) {
      const totalSize = await probeVideoRangeSupport(url);
      if (totalSize && totalSize >= chunkSize * 2) {
        await writeJsonAtomic(metadataPath, {
          url,
          mode: "parallel",
          totalSize,
          chunkSize,
        });
        await downloadVideoInParallel(url, temporary, totalSize, options);
        await rename(temporary, filePath);
        await unlink(metadataPath).catch(() => undefined);
        return;
      }
    }
    await writeJsonAtomic(metadataPath, { url, mode: "sequential" });

    for (let attempt = 0; attempt < 12; attempt++) {
      const response = await fetch(url, {
        headers: {
          ...VIDEO_REQUEST_HEADERS,
          ...(offset > 0 ? { Range: `bytes=${offset}-` } : {}),
        },
        signal: AbortSignal.timeout(120_000),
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
        options.log?.(`视频下载完成：${(currentSize / 1024 / 1024).toFixed(1)} MB`);
        break;
      }
      options.log?.(
        `视频分片下载 ${attempt + 1}/12：${(currentSize / 1024 / 1024).toFixed(1)} MB`,
      );
    }
    if (offset === 0) {
      throw new Error("下载后文件为空");
    }
    await rename(temporary, filePath);
    await unlink(metadataPath).catch(() => undefined);
  } catch (directError) {
    if (!options.fallbackDownload) throw directError;
    options.warn?.(
      `CDN 直连下载失败，改用 PinchTab 浏览器会话：${(directError as Error).message}`,
    );
    await options.fallbackDownload(url, filePath);
  }
  if (!(await fileExists(filePath))) {
    throw new Error(`PinchTab 未生成下载文件：${filePath}`);
  }
}

export async function extractWangpaizhimeiFirstEpisodeVideoUrl(
  api: WangpaizhimeiPageApi,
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
    throw new WangpaizhimeiDownloadError(
      "WANG_FIRST_EPISODE_VIDEO_NOT_FOUND",
      "王牌智媒任务详情中找不到第一集视频地址",
    );
  }
  return url;
}
