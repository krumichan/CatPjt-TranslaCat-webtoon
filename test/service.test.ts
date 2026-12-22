import assert from "node:assert/strict";
import { mkdtemp, readdir, rm } from "node:fs/promises";
import { join, resolve } from "node:path";
import { after, before, test } from "node:test";
import mysql from "mysql2/promise";
import { createApp } from "../src/app.js";
import { gatewayPrincipal } from "../src/http/auth.js";
import { PrivateAssets } from "../src/adapters/storage/private-assets.js";
import { Tickets } from "../src/assets/tickets.js";
import type { AssetStorage } from "../src/jobs/ports.js";
import { JOBS, MINUTE } from "../src/jobs/model.js";
import { EpisodeLinks, MIMI_EPISODE } from "../src/adapters/http/episode-links.js";
import { Jobs } from "../src/jobs/service.js";
import { OcrClient } from "../src/adapters/http/ocr-client.js";
import { Repository } from "../src/adapters/mysql/job-store.js";
import { Worker } from "../src/jobs/worker.js";
import { mockOcr, png, zip } from "./fixture.js";

const ACCOUNT = "9101";
const OTHER = "9102";
const GATEWAY = "synthetic-gateway-key-fixture-0001";
const LIFECYCLE = "synthetic-lifecycle-key-fixture-0002";
const PUBLIC = new URL("https://assets.example.test");
const FRONTEND = "https://app.example.test";
const signal = new AbortController().signal;
const requests: string[] = [];
let time = 1_800_000_000_000;
let storageRoot: string;
let pool: ReturnType<typeof mysql.createPool>;
let mock: Awaited<ReturnType<typeof mockOcr>>;
let assets: AssetStorage;
let cleanupFailure = false;
let repo: Repository;
let worker: Worker;
let app: ReturnType<typeof createApp>;

type Page = { pageId: string; order: number; fileName: string; state: string; failure?: { code: string } };
type Job = { jobId: string; revision: number; status: string; pages: Page[];
  uploadComplete?: boolean;
  attribution?: { creator: string };
  uploads?: { url: string; headers: Record<string, string> }[] };

before(async () => {
  // 接続先はループバックだけに限定し、実データベースをテストで使用しない。
  const db = new URL(process.env.WEBTOON_TEST_DATABASE_URL ?? "file:///missing-fixture");
  assert.equal(db.protocol, "mysql:");
  assert.equal(db.hostname, "127.0.0.1");
  assert.equal(db.pathname, "/webtoon_fixture");
  assert.ok(process.env.WEBTOON_TEST_ROOT, "Set WEBTOON_TEST_ROOT to the runner-owned result directory");
  storageRoot = await mkdtemp(join(resolve(process.env.WEBTOON_TEST_ROOT), "private-assets-"));
  pool = mysql.createPool(db.toString());
  const filesystem = new PrivateAssets(storageRoot);
  assets = {
    write: filesystem.write.bind(filesystem),
    read: filesystem.read.bind(filesystem),
    /** Simulate one storage-side delete failure while SQL keeps the durable cleanup reservation. */
    async removeJob(id) {
      if (cleanupFailure) throw new Error("synthetic storage deletion failure");

      await filesystem.removeJob(id);
    },
  };
  repo = new Repository(pool);
  mock = await mockOcr();
  const linkImage = await png(21);
  const mockLink: typeof fetch = async (input, init) => {
    const url = String(input);
    requests.push(url);
    assert.equal(init?.redirect, "error");
    if (url === MIMI_EPISODE) return new Response(`<div id="comic">
      <img src="/wp-content/uploads/2011/06/p10.png">
      <img src="https://forbidden.example.test/ad.png">
      <img src="/wp-content/uploads/2011/06/p2.png"></div>`, { headers: { "content-type": "text/html" } });
    return new Response(new Uint8Array(linkImage), { headers: { "content-type": "image/png" } });
  };
  const links = new EpisodeLinks(new Set([MIMI_EPISODE]), mockLink);
  const tickets = new Tickets(PUBLIC, Buffer.from("synthetic-asset-key-fixture-0003"));
  const jobs = new Jobs(repo, assets, tickets, links, () => time);
  worker = new Worker(repo, assets, links, new OcrClient(mock.url, "mock-ocr-only"), () => time);
  app = createApp({
    jobs, worker, resolvePrincipal: gatewayPrincipal(Buffer.from(GATEWAY)), lifecycleKey: Buffer.from(LIFECYCLE),
    allowedOrigins: new Set([FRONTEND]),
    readiness: async () => { await pool.query("SELECT 1 FROM webtoon_jobs LIMIT 0"); },
  });
  await app.ready();
});

after(async () => {
  await app?.close();
  await mock?.close();
  await pool?.end();
  if (storageRoot) await rm(storageRoot, { recursive: true, force: true });
  console.log(JSON.stringify({ fixtureProcessPeakRssKiB: process.resourceUsage().maxRSS }));
});

test("standalone listener exposes readiness and authenticates a representative REST route", async () => {
  // OS が選んだ loopback ポートで Fastify を起動し、DB と公開経路を実際の HTTP で確認する。
  const startedAt = performance.now();
  const listening = await app.listen({ host: "127.0.0.1", port: 0 });
  const startupMs = Math.round(performance.now() - startedAt);
  const requestAt = performance.now();
  const ready = await fetch(new URL("/health/ready", listening));
  assert.equal(ready.status, 200);
  assert.deepEqual(await ready.json(), { status: "ready" });

  // 準備確認の後で認証なしと別の所有者を順に試し、両者が異なる公開結果になることを確かめる。
  const denied = await fetch(new URL(`${JOBS}/00000000-0000-0000-0000-000000000001`, listening));
  assert.equal(denied.status, 401);
  const missing = await fetch(new URL(`${JOBS}/00000000-0000-0000-0000-000000000001`, listening), {
    headers: auth(OTHER),
  });
  assert.equal(missing.status, 404);
  console.log(JSON.stringify({ fixtureListenMs: startupMs, fixtureThreeHttpRequestsMs: Math.round(
    performance.now() - requestAt,
  ) }));
});

test("ZIP order, owner isolation, OCR partial failure, selective retry and expiring original", async () => {
  // アーカイブには自然順とは異なる順で三枚を入れる。
  const archive = zip([["page10.png", await png(10)], ["page2.png", await png(6)], ["page1.png", await png(4)]]);
  const source = { kind: "ZIP", archive: declaration("episode.zip", archive, "application/zip") };
  const created = await create(ACCOUNT, source, "zip-create");
  const repeated = await create(ACCOUNT, source, "zip-create");
  assert.equal(repeated.jobId, created.jobId);
  const path = `${JOBS}/${created.jobId}`;
  assert.equal((await app.inject({ url: path, headers: auth(OTHER) })).statusCode, 404);
  assert.equal((await app.inject({ url: path, headers: { "x-webtoon-principal": ACCOUNT } })).statusCode, 401);

  // 所有者を検証した後に、署名付きアップロードが認める入力境界を確認する。
  const ticket = created.uploads![0]!;
  const preflight = await app.inject({
    method: "OPTIONS", url: ticket.url, headers: { origin: FRONTEND, "access-control-request-method": "PUT" },
  });
  assert.equal(preflight.headers["access-control-allow-origin"], FRONTEND);
  assert.equal(preflight.statusCode, 204);
  assert.equal((await app.inject({ method: "PUT", url: ticket.url, headers: ticket.headers, payload: archive })).statusCode,
    204);

  // 選択前の検証順を照合し、逆順の一部選択が確定することを確認する。
  await change(path, "prepare", "zip-prepare");
  await worker.tick(signal);
  const ready = await get(path);
  assert.equal(ready.status, "READY");
  assert.deepEqual(ready.pages.map((page) => page.fileName), ["page1.png", "page2.png", "page10.png"]);
  const [first, second, tenth] = ready.pages;
  await change(path, "start", "stale", { revision: ready.revision - 1, pageIds: [tenth!.pageId] }, 409);
  const selection = { revision: ready.revision, pageIds: [tenth!.pageId, second!.pageId] };
  await change(path, "start", "zip-start", selection);
  assert.equal((await app.inject({ url: `${path}/pages/${tenth!.pageId}`, headers: auth(OTHER) })).statusCode, 404);
  assert.equal((await app.inject({ url: `${path}/pages/${first!.pageId}`, headers: auth(ACCOUNT) })).statusCode, 404);

  // 並行 tick でも同時実行は一件とし、一時障害は三回でページ失敗にする。
  mock.temporarilyFail.add(6);
  await Promise.all([worker.tick(signal), worker.tick(signal)]);
  await worker.tick(signal);
  time += 1_000;
  await worker.tick(signal);
  time += 2_000;
  await worker.tick(signal);
  const partial = await get(path);
  assert.equal(partial.status, "PARTIAL_FAILED");
  assert.deepEqual(partial.pages.map(({ fileName, order, state }) => [fileName, order, state]), [
    ["page10.png", 0, "READY"], ["page2.png", 1, "FAILED"],
  ]);
  assert.deepEqual(mock.seen, [10, 6, 6, 6]);
  assert.equal(mock.peak(), 1);
  await change(path, "retry", "bad-retry", { revision: partial.revision, pageIds: [tenth!.pageId] }, 400);
  mock.temporarilyFail.delete(6);
  await change(path, "retry", "zip-retry", { revision: partial.revision, pageIds: [second!.pageId] });
  await worker.tick(signal);
  assert.equal((await get(path)).status, "SUCCEEDED");
  assert.deepEqual(mock.seen, [10, 6, 6, 6, 6]);

  // セッション抜きの署名 URL、改変された署名と時刻、期限後の再発行を検証する。
  const pageURL = `${path}/pages/${tenth!.pageId}`;
  const page = (await app.inject({ url: pageURL, headers: auth(ACCOUNT) })).json().body;
  assert.equal(page.ocrContractVersion, 1);
  assert.equal(page.segments[0].translatedText, "시험");
  const original = await app.inject({ url: page.originalURL });
  assert.equal(original.statusCode, 200);
  assert.equal(original.headers["cache-control"], "private, no-store");
  assert.deepEqual(original.rawPayload, await png(10));
  const tampered = new URL(page.originalURL);
  tampered.searchParams.set("ticket", "a".repeat(43));
  assert.equal((await app.inject({ url: tampered.toString() })).statusCode, 404);
  tampered.searchParams.set("expires", String(time + 10 * MINUTE));
  tampered.searchParams.set("ticket", new URL(page.originalURL).searchParams.get("ticket")!);
  assert.equal((await app.inject({ url: tampered.toString() })).statusCode, 404);
  time += 5 * MINUTE;
  assert.equal((await app.inject({ url: page.originalURL })).statusCode, 404);
  const fresh = (await app.inject({ url: pageURL, headers: auth(ACCOUNT) })).json().body;
  assert.equal((await app.inject({ url: fresh.originalURL })).statusCode, 200);
});

test("approved link maintains DOM order and cancellation prevents a late result", async () => {
  // 非許可 URL は外部取得の前に拒否し、掲載順は自然順に変更しない。
  const denied = await app.inject({ method: "POST", url: JOBS, headers: { ...auth(ACCOUNT),
    "idempotency-key": "link-denied" }, payload: {
    sourceLanguage: "ja", targetLanguage: "ko", source: { kind: "LINK", url: "https://example.test/" },
  } });
  assert.equal(denied.statusCode, 422);
  assert.deepEqual(requests, []);
  const job = await create(ACCOUNT, { kind: "LINK", url: MIMI_EPISODE }, "link-create");
  const path = `${JOBS}/${job.jobId}`;
  await worker.tick(signal);
  const ready = await get(path);
  assert.deepEqual(ready.pages.map((page) => page.fileName), ["p10.png", "p2.png"]);
  assert.equal(ready.attribution?.creator, "Nina Paley");
  assert.deepEqual(requests, [MIMI_EPISODE]);
  await change(path, "start", "link-start", { revision: ready.revision, pageIds: ready.pages.map((p) => p.pageId) });

  // 実行中に取り消してから OCR 応答を解放する。
  const paused = mock.pause();
  const processing = worker.tick(signal);
  try {
    await Promise.race([paused.entered, processing.then(() => assert.fail("OCR did not begin"))]);
    await change(path, "cancel", "link-cancel");
  } finally {
    paused.resume();
    await processing;
  }

  // OCR が実際に戻った後で、遅延結果の非公開と残りページの取消を両方確認する。
  assert.deepEqual((await get(path)).pages.map((page) => page.state), ["CANCELLED", "CANCELLED"]);
  const page = (await app.inject({ url: `${path}/pages/${ready.pages[0]!.pageId}`, headers: auth(ACCOUNT) })).json().body;
  assert.deepEqual(page.segments, []);
  assert.equal(requests.length, 2);
});

test("file preparation checks the uploaded image and account deletion revokes tickets and purges storage", async () => {
  // 有効画像とサイズだけ正しい不正画像を同じ下書きに入れる。
  const data = await png(8);
  const malformed = Buffer.from("bad image");
  const job = await create(ACCOUNT, {
    kind: "FILES", files: [declaration("b.png", data, "image/png"), declaration("x.png", malformed, "image/png")],
  }, "files-create");
  const path = `${JOBS}/${job.jobId}`;
  const [valid, invalid] = job.uploads!;
  await change(path, "prepare", "files-prepare", undefined, 409);
  assert.equal((await app.inject({ method: "PUT", url: valid!.url, headers: valid!.headers, payload: data })).statusCode,
    204);
  assert.equal((await app.inject({
    method: "PUT", url: invalid!.url, headers: invalid!.headers, payload: malformed,
  })).statusCode, 204);
  await change(path, "prepare", "files-prepare");
  await worker.tick(signal);
  const ready = await get(path);
  assert.deepEqual(ready.pages.map((p) => p.fileName), ["b.png"]);
  const page = (await app.inject({ url: `${path}/pages/${ready.pages[0]!.pageId}`, headers: auth(ACCOUNT) })).json().body;
  assert.equal((await app.inject({ url: page.originalURL })).statusCode, 200);

  // 通知後は原本を直ちに閉じ、掃除後も再発行と同じ ID の再作成を拒否する。
  const deletion = `/internal/v1/webtoon/accounts/${ACCOUNT}/delete`;
  const operationId = "10000000-0000-0000-0000-000000000001";
  const payload = { operationId, requestedAtUtc: "2026-12-05T00:00:00Z" };
  const query = `${deletion}?operationId=${operationId}`;
  assert.equal((await app.inject({ method: "POST", url: deletion, headers: auth(ACCOUNT) })).statusCode, 404);
  assert.equal((await app.inject({
    method: "POST", url: deletion, headers: { "x-webtoon-lifecycle-key": LIFECYCLE }, payload,
  })).statusCode, 202);
  assert.equal((await app.inject({ url: page.originalURL })).statusCode, 404);
  const lifecycleHeaders = { "x-webtoon-lifecycle-key": LIFECYCLE };
  assert.equal((await app.inject({ url: query, headers: lifecycleHeaders })).json().body.complete, false);

  // 掃除が途中で失敗しても原本の閲覧は閉じたままにし、次回の実行で完了させる。
  cleanupFailure = true;
  let failures = 0;
  await worker.cleanup(() => { failures += 1; });
  assert.ok(failures > 0);
  assert.equal((await app.inject({ url: query, headers: lifecycleHeaders })).json().body.complete, false);
  assert.equal((await app.inject({ url: page.originalURL })).statusCode, 404);
  cleanupFailure = false;
  await worker.cleanup(() => assert.fail("account cleanup failed"));
  assert.equal((await app.inject({ url: query, headers: lifecycleHeaders })).json().body.complete, true);
  assert.deepEqual(await readdir(storageRoot), []);
  const deleted = await app.inject({ url: path, headers: auth(ACCOUNT) });
  assert.equal(deleted.statusCode, 404);
});

test("only expired incomplete uploads release slots, and a late restart preserves finished uploads", async () => {
  // 同じ所有者で、全件受信・一部受信・未送信を含む四枠を同時刻に確保する。
  const image = await png(12);
  const source = {
    kind: "FILES", files: [declaration("a.png", image, "image/png"), declaration("b.png", image, "image/png")],
  };
  const full = await create(OTHER, source, "full");
  const partial = await create(OTHER, source, "partial");
  await create(OTHER, source, "empty-a");
  await create(OTHER, source, "empty-b");
  assert.equal(full.uploadComplete, false);

  // 管理 API と同じ所有者と鍵で実際の HTTP 境界を通す。
  const mutate = (job: Job, action: string, key: string, payload?: object) => app.inject({
    method: "POST", url: `${JOBS}/${job.jobId}/${action}`, headers: { ...auth(OTHER), "idempotency-key": key }, payload,
  });
  const attemptCreate = () => app.inject({
    method: "POST", url: JOBS, headers: { ...auth(OTHER), "idempotency-key": "sixth" },
    payload: { sourceLanguage: "ja", targetLanguage: "ko", source },
  });
  for (const ticket of [...full.uploads!, partial.uploads![0]!]) {
    const response = await app.inject({ method: "PUT", url: ticket.url, headers: ticket.headers, payload: image });
    assert.equal(response.statusCode, 204);
  }

  // 14 分時点は五件目まで受け付ける。最後の PUT が先に確定したタブを破棄しない。
  time += 14 * MINUTE;
  const newer = await create(OTHER, source, "fifth");
  const blocked = await attemptCreate();
  assert.equal(blocked.statusCode, 429);
  assert.equal(blocked.json().body.openJobIds.length, 5);
  assert.ok(blocked.json().body.openJobIds.includes(full.jobId));
  assert.equal((await mutate(partial, "prepare", "wait")).json().body.errorCode, "UPLOAD_INCOMPLETE");
  assert.equal((await mutate(full, "cancel", "late", { ifIncomplete: true })).statusCode, 409);

  // 15 分ちょうどに古い未完了の三件だけを枠から外し、全件受信したジョブの準備は拒否しない。
  time += MINUTE;
  assert.equal((await mutate(partial, "prepare", "wait")).json().body.errorCode, "UPLOAD_TICKET_EXPIRED");
  assert.equal((await attemptCreate()).statusCode, 201);
  await create(OTHER, source, "seventh");
  await create(OTHER, source, "eighth");
  const count = () => repo.account(OTHER, {}, async (tx) => (await tx.openJobIds(time)).length);
  assert.equal(await count(), 5);

  // 16 分時点で準備済みの状態も守る。取消が先のときは後着 PUT を拒否し、次の入力に枠を返す。
  time += MINUTE;
  assert.equal((await mutate(full, "prepare", "proceed")).statusCode, 202);
  assert.equal((await mutate(full, "cancel", "late", { ifIncomplete: true })).statusCode, 409);
  const discard = () => mutate(newer, "cancel", "discard", { ifIncomplete: true });
  assert.equal((await discard()).json().body.status, "CANCELLED");
  assert.equal((await discard()).statusCode, 202);
  const late = newer.uploads![0]!;
  const response = await app.inject({ method: "PUT", url: late.url, headers: late.headers, payload: image });
  assert.equal(response.statusCode, 409);
  assert.equal(await count(), 4);
  await create(OTHER, source, "replacement");
  assert.equal(await count(), 5);
});

const auth = (owner: string) => ({ "x-webtoon-principal": owner, "x-webtoon-gateway-key": GATEWAY });
const declaration = (fileName: string, bytes: Buffer, contentType: string) =>
  ({ clientFileId: fileName, fileName, contentType, sizeBytes: bytes.length });

// 作成要求を既存クライアントと同じ envelope とステータスで呼び出す。
async function create(owner: string, source: object, key: string): Promise<Job> {
  const response = await app.inject({
    method: "POST", url: JOBS, headers: { ...auth(owner), "idempotency-key": key },
    payload: { sourceLanguage: "ja", targetLanguage: "ko", source },
  });
  assert.equal(response.statusCode, 201, response.body);
  return response.json().body;
}

// テスト側から所有者の現在の状態を取得する。
async function get(path: string): Promise<Job> {
  const response = await app.inject({ url: path, headers: auth(ACCOUNT) });
  assert.equal(response.statusCode, 200, response.body);
  return response.json().body;
}

// 冪等キー付きの変更要求を一回送り、想定した結果コードを確認する。
async function change(path: string, action: string, key: string, payload?: object, status = 202): Promise<void> {
  const response = await app.inject({
    method: "POST", url: `${path}/${action}`, headers: { ...auth(ACCOUNT), "idempotency-key": key }, payload,
  });
  assert.equal(response.statusCode, status, response.body);
}
