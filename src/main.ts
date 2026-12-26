import mysql from "mysql2/promise";
import { createApp } from "./app.js";
import { storage, readConfiguration } from "./config.js";
import { EpisodeLinks } from "./adapters/http/episode-links.js";
import { OcrClient } from "./adapters/http/ocr-client.js";
import { Repository } from "./adapters/mysql/job-store.js";
import { Tickets } from "./assets/tickets.js";
import { gatewayPrincipal } from "./http/auth.js";
import { Jobs } from "./jobs/service.js";
import { Worker } from "./jobs/worker.js";

// 必要なサービスだけを接続し、一プロセスに一つの専用ワーカーと後始末ループを起動する。
async function start(): Promise<void> {
  const { databaseUrl, publicOrigin, ai, gatewayKey, lifecycleKey, assetKey, ca, allowedOrigins,
    approvedLinks, host, port } = readConfiguration();
  const { assets, close: closeStorage } = storage();
  const tickets = new Tickets(publicOrigin, assetKey);
  const links = new EpisodeLinks(approvedLinks);
  const ocr = ai ? new OcrClient(ai.origin, ai.key) : undefined;

  // 開発・運用とも自動 DDL を行わない。既定の TiDB 設定は悲観トランザクションを前提にする。
  const pool = mysql.createPool({
    uri: databaseUrl, connectionLimit: 10, ssl: ca ? { ca, rejectUnauthorized: true, verifyIdentity: true } : undefined,
  });
  const repo = new Repository(pool);
  // 受付と実行で同じ接続判断を使う。切り離し中も準備・取消・資産の回収は継続する。
  const jobs = new Jobs(repo, assets, tickets, links, Date.now, ocr !== undefined);
  const worker = new Worker(repo, assets, links, ocr);
  // 書き込み予約の表が未適用なら、削除やアップロードを受け付ける前に止める。
  const readiness = async () => {
    await pool.query("SELECT 1 FROM webtoon_jobs LIMIT 0");
    await pool.query(
      `SELECT intent_id, job_id, revision, objects_json, started_at, discard_at,
              multipart_scope, recover_at, fenced FROM webtoon_asset_writes LIMIT 0`,
    );
  };
  const app = createApp({ jobs, worker, resolvePrincipal: gatewayPrincipal(gatewayKey), lifecycleKey, allowedOrigins,
    readiness });
  // 必要な DB 表を読めることを確認してから待ち受ける。失敗時にはここまでに作った DB・アセット接続を閉じる。
  try {
    await readiness();
    await app.listen({ host, port });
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

    // 新しい作業を止めてから実行中 I/O を中断し、残りの処理が完了してから共有接続を解放する。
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
