import { S3Client } from "@aws-sdk/client-s3";
import mysql from "mysql2/promise";
import { createApp, gatewayPrincipal } from "./app.js";
import { PrivateAssets, Tickets, type AssetStorage } from "./assets.js";
import { EpisodeLinks } from "./input.js";
import { Jobs } from "./jobs.js";
import { OcrClient } from "./ocr.js";
import { R2Assets } from "./r2.js";
import { Repository } from "./repository.js";
import { Worker } from "./worker.js";

// 必須設定を確認する。値そのものは診断に含めない。
function required(name: string): string {
  const value = process.env[name];
  if (!value?.trim()) throw new Error(`${name} is required`);
  return value;
}

// 外部向け origin には HTTPS、隔離した開発環境にだけ loopback HTTP を許可する。
function origin(value: string, name: string, allowInternalHttp = false): URL {
  const url = new URL(value);
  const loopback = ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname);
  if (!url.hostname || url.username || url.password || url.search || url.hash || url.pathname !== "/" ||
      (url.protocol !== "https:" && !(url.protocol === "http:" && (loopback || allowInternalHttp)))) {
    throw new Error(`${name} must be an HTTP(S) origin`);
  }
  return url;
}

// ゲートウェイ、退会、アセット用の資格情報を独立させる。
function credential(name: string): Buffer {
  const bytes = Buffer.from(required(name));
  if (bytes.length < 32) throw new Error(`${name} must have at least 32 UTF-8 bytes`);
  return bytes;
}

// 開発用のファイルストレージと非公開 R2 を環境設定で選び、他サービスのストレージ設定を参照しない。
function storage(): { assets: AssetStorage; close?: () => void } {
  const driver = process.env.WEBTOON_ASSET_DRIVER ?? "filesystem";
  if (driver === "filesystem") return { assets: new PrivateAssets(required("WEBTOON_ASSET_DIR")) };
  if (driver !== "r2") throw new Error("Invalid WEBTOON_ASSET_DRIVER");
  const account = required("WEBTOON_R2_ACCOUNT_ID");
  const bucket = required("WEBTOON_R2_BUCKET");
  if (!/^[0-9a-f]{32}$/.test(account) || !/^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$/.test(bucket)) {
    throw new Error("Invalid R2 account or bucket");
  }
  const client = new S3Client({
    endpoint: `https://${account}.r2.cloudflarestorage.com`, region: "auto", forcePathStyle: true, maxAttempts: 2,
    requestChecksumCalculation: "WHEN_REQUIRED", responseChecksumValidation: "WHEN_REQUIRED",
    credentials: {
      accessKeyId: required("WEBTOON_R2_ACCESS_KEY_ID"),
      secretAccessKey: required("WEBTOON_R2_SECRET_ACCESS_KEY"),
    },
  });
  return { assets: new R2Assets(client, bucket), close: () => client.destroy() };
}

// 必要なサービスだけを接続し、一プロセスに一つの専用ワーカーと後始末ループを起動する。
async function start(): Promise<void> {
  if (required("WEBTOON_OCR_EXECUTION") !== "dedicated") {
    throw new Error("WEBTOON_OCR_EXECUTION must be dedicated");
  }
  const databaseUrl = required("WEBTOON_DATABASE_URL");
  const db = new URL(databaseUrl);
  if (db.protocol !== "mysql:" || db.pathname.length < 2 || db.search || db.hash) {
    throw new Error("WEBTOON_DATABASE_URL must identify a MySQL database");
  }
  const publicOrigin = origin(required("WEBTOON_PUBLIC_ORIGIN"), "WEBTOON_PUBLIC_ORIGIN");
  const aiOrigin = origin(required("WEBTOON_AI_ORIGIN"), "WEBTOON_AI_ORIGIN", true);
  const gatewayKey = credential("WEBTOON_GATEWAY_KEY");
  const lifecycleKey = credential("WEBTOON_LIFECYCLE_KEY");
  const assetKey = credential("WEBTOON_ASSET_SIGNING_KEY");
  if (new Set([gatewayKey, lifecycleKey, assetKey].map((key) => key.toString("hex"))).size !== 3) {
    throw new Error("WEBTOON_GATEWAY_KEY, WEBTOON_LIFECYCLE_KEY and WEBTOON_ASSET_SIGNING_KEY must differ");
  }
  const ca = process.env.WEBTOON_DATABASE_CA_PEM;
  const allowedOrigins = new Set((process.env.WEBTOON_ALLOWED_ORIGINS ?? "").split(",").filter(Boolean)
    .map((value) => origin(value.trim(), "WEBTOON_ALLOWED_ORIGINS").origin));
  const approvedLinks = new Set((process.env.WEBTOON_APPROVED_EPISODES ?? "").split(",").map((url) => url.trim()));
  const port = Number(process.env.WEBTOON_PORT ?? "3082");
  if (!Number.isInteger(port) || port < 1 || port > 65_535) throw new Error("Invalid WEBTOON_PORT");
  const { assets, close: closeStorage } = storage();
  const tickets = new Tickets(publicOrigin, assetKey);
  const links = new EpisodeLinks(approvedLinks);
  const ocr = new OcrClient(aiOrigin, required("WEBTOON_AI_API_KEY"));

  // 開発・運用とも自動 DDL を行わない。既定の TiDB 設定は悲観トランザクションを前提にする。
  const pool = mysql.createPool({
    uri: databaseUrl, connectionLimit: 10, ssl: ca ? { ca, rejectUnauthorized: true } : undefined,
  });
  const repo = new Repository(pool);
  const jobs = new Jobs(repo, assets, tickets, links);
  const worker = new Worker(repo, assets, links, ocr);
  const readiness = async () => { await pool.query("SELECT 1 FROM webtoon_jobs LIMIT 0"); };
  const app = createApp({ jobs, worker, resolvePrincipal: gatewayPrincipal(gatewayKey), lifecycleKey, allowedOrigins,
    readiness });
  try {
    await readiness();
    await app.listen({ host: process.env.WEBTOON_BIND ?? "127.0.0.1", port });
  } catch (error) {
    await pool.end();
    closeStorage?.();
    throw error;
  }

  // 同じ周期が重複しても一件ずつ動作する。終了時は OCR I/O を中断し実行権を失効に委ねる。
  const stop = new AbortController();
  let running: Promise<void> | undefined;
  let cleaning: Promise<void> | undefined;
  const poll = setInterval(() => {
    running ??= worker.tick(stop.signal).catch(() => console.error("Webtoon worker tick failed"))
      .finally(() => { running = undefined; });
  }, 250);
  const cleanup = setInterval(() => {
    cleaning ??= worker.cleanup(() => console.error("Webtoon job cleanup failed"))
      .catch(() => console.error("Webtoon cleanup scan failed")).finally(() => { cleaning = undefined; });
  }, 30_000);

  const shutdown = async () => {
    if (stop.signal.aborted) return;
    clearInterval(poll);
    clearInterval(cleanup);
    stop.abort();
    await Promise.all([app.close(), running, cleaning]);
    await pool.end();
    closeStorage?.();
  };
  for (const signal of ["SIGINT", "SIGTERM"] as const) {
    process.once(signal, () => { void shutdown().catch(() => { process.exitCode = 1; }); });
  }
}

start().catch(() => {
  console.error("Webtoon startup failed. Check required configuration, schema and runner access.");
  process.exitCode = 1;
});
