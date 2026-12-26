import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdtemp, readdir, rm } from "node:fs/promises";
import { join, resolve } from "node:path";
import { after, before, test } from "node:test";
import type { S3Client, DeleteObjectsCommand } from "@aws-sdk/client-s3";
import mysql from "mysql2/promise";
import { createApp } from "../src/app.js";
import { readConfiguration, storage } from "../src/config.js";
import { gatewayPrincipal } from "../src/http/auth.js";
import { R2Assets } from "../src/adapters/storage/r2-assets.js";
import { PrivateAssets } from "../src/adapters/storage/private-assets.js";
import { Tickets } from "../src/assets/tickets.js";
import type { AssetStorage } from "../src/jobs/ports.js";
import { JOBS, MINUTE } from "../src/jobs/model.js";
import { EpisodeLinks, MIMI_EPISODE } from "../src/adapters/http/episode-links.js";
import { recoverStoppedWrite } from "../src/jobs/asset-writes.js";
import { fixtureReceipt } from "./write-receipt.js";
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
let pause: (name: string) => Promise<void> = async () => {};
let repo: Repository;
let worker: Worker;
let peer: Worker;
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
  // 一接続でもロック外の I/O と取消・退会が並行できることを検査する。
  pool = mysql.createPool({ uri: db.toString(), connectionLimit: 1 });
  const filesystem = new PrivateAssets(storageRoot);
  assets = {
    // 書き込みは保存前、読み取りはバイト取得後で保留し、実際の遅延応答を再現する。
    async write(job, object, kind, bytes) {
      await pause("write-" + kind);
      await filesystem.write(job, object, kind, bytes);
    },
    async read(job, object, kind) {
      const bytes = await filesystem.read(job, object, kind);
      await pause("read-" + kind);
      return bytes;
    },
    discard: filesystem.discard.bind(filesystem),
    /** Simulate one storage-side delete failure while SQL keeps the durable cleanup reservation. */
    async removeJob(id) {
      if (cleanupFailure) throw new Error("synthetic storage deletion failure");

      await pause("remove");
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
  peer = new Worker(repo, assets, links, new OcrClient(mock.url, "mock-ocr-only"), () => time);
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

// 先頭の一件だけを停止する。タイムアウト時も解放し、ロック退行がテスト全体を停止させない。
async function during<T>(operation: string, start: () => Promise<T>, concurrent: () => Promise<void>): Promise<T> {
  let release!: () => void;
  let entered!: () => void;
  const blocked = new Promise<void>((resolve) => { entered = resolve; });
  const resume = new Promise<void>((resolve) => { release = resolve; });
  const previous = pause;
  pause = async (name) => {
    if (name !== operation) return previous(name);
    pause = previous;
    entered();
    await resume;
  };

  // プールは一接続だけ。I/O 中に接続を占有すると競合側の SQL は完了できない。
  let timer: NodeJS.Timeout | undefined;
  const limit = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error("Blocked during " + operation)), 4_000);
  });
  const pending = start();
  try {
    await Promise.race([blocked, limit, pending.then(() => assert.fail("Missing " + operation))]);
    const begin = performance.now();
    await Promise.race([concurrent(), limit]);
    console.log(JSON.stringify({ operation, concurrentMs: Math.ceil(performance.now() - begin) }));
  } finally {
    clearTimeout(timer);
    pause = previous;
    release();
    await pending;
  }
  return pending;
}

// 正規チケットを再利用して異なる PUT を同じアップロード先へ送れるようにする。
async function put(job: Job, payload: Buffer) {
  const { url, headers } = job.uploads![0]!;
  return app.inject({ method: "PUT", url, headers, payload });
}

test("racing uploads keep the committed bytes and cancelled preparation cannot publish", async () => {
  const bytes = await png(15);
  const job = await create(ACCOUNT, {
    kind: "FILES", files: [declaration("race.png", bytes, "image/png")],
  }, "race-create");
  const path = `${JOBS}/${job.jobId}`;

  // 後着の正規入力を先に確定し、遅れて戻った異なる内容がそれを破壊しないことを確かめる。
  const late = await during("write-upload", () => put(job, Buffer.alloc(bytes.length)), async () => {
    assert.equal((await put(job, bytes)).statusCode, 204);
    assert.equal((await put(job, bytes)).statusCode, 204);
    assert.equal((await get(path)).uploads![0]!.url, job.uploads![0]!.url);
  });
  assert.equal(late.statusCode, 409);
  await worker.cleanup(() => assert.fail("upload discard"));
  assert.equal((await readdir(join(storageRoot, job.jobId))).length, 1);

  // 正規画像の準備中に取り消す。保存した候補だけが回収され、確定済み入力は残る。
  await change(path, "prepare", "race-prepare");
  await during("write-original", () => worker.tick(signal), async () => {
    await change(path, "cancel", "race-cancel");
  });
  await worker.cleanup(() => assert.fail("original discard"));
  const state = await get(path);
  assert.equal(state.status, "CANCELLED");
  assert.deepEqual(state.pages, []);
  const files = await readdir(join(storageRoot, job.jobId));
  assert.equal(files.length, 1);
  assert.match(files[0]!, /\.upload$/);
});

test("late OCR and reads cannot cross cancellation, earlier success remains readable", async () => {
  // 一枚目のみ確定し、二枚目の保存と一枚目の読み取りを同時に遅延させる。
  const job = await create(ACCOUNT, { kind: "LINK", url: MIMI_EPISODE }, "ocr-race-create");
  const path = `${JOBS}/${job.jobId}`;
  await worker.tick(signal);
  const ready = await get(path);
  await change(path, "start", "ocr-race-start", {
    revision: ready.revision, pageIds: ready.pages.map((p) => p.pageId),
  });
  await worker.tick(signal);
  const url = `${path}/pages/${ready.pages[0]!.pageId}`;
  const read = async () => app.inject({ url, headers: auth(ACCOUNT) });
  const original = (await read()).json().body.originalURL;

  // 取消はどの GET・PUT の再開も待たずに確定する。取消前の版を読み取った要求には応答を公開しない。
  await during("write-result", () => worker.tick(signal), async () => {
    const stale = await during("read-result", read, async () => {
      const image = await during("read-original", async () => app.inject({ url: original }), async () => {
        await change(path, "cancel", "ocr-race-cancel");
      });
      assert.equal(image.statusCode, 404);
    });
    assert.equal(stale.statusCode, 404);
  });

  // 未確定の二枚目の結果と原本のみ回収し、一枚目は新しい照会で読み取れる。
  await worker.cleanup(() => assert.fail("OCR discard"));
  assert.deepEqual((await get(path)).pages.map((p) => p.state), ["READY", "CANCELLED"]);
  assert.equal((await read()).json().body.segments[0].translatedText, "시험");
  assert.equal((await app.inject({ url: original })).statusCode, 200);
  assert.equal((await readdir(join(storageRoot, job.jobId))).length, 2);
});

test("a late link PUT cannot replace the result of a newer worker lease", async () => {
  // 一枚を選択し、最初のリースでの原本保存をブロックする。
  const job = await create(ACCOUNT, { kind: "LINK", url: MIMI_EPISODE }, "lease-create");
  const path = `${JOBS}/${job.jobId}`;
  await worker.tick(signal);
  const ready = await get(path);
  const pageId = ready.pages[0]!.pageId;
  await change(path, "start", "lease-start", { revision: ready.revision, pageIds: [pageId] });

  // 旧ワーカーへ中断通知が届かなくても、別プロセス相当のワーカーが新しい版を確定できる。
  let committed: string[] = [];
  const folder = join(storageRoot, job.jobId);
  await during("write-original", () => worker.tick(signal), async () => {
    time += 2 * MINUTE;
    await peer.tick(signal);
    assert.equal((await get(path)).status, "SUCCEEDED");
    committed = (await readdir(folder)).sort();
    assert.equal(committed.length, 2);
  });

  // 旧試行のキーだけ回収する。確定した原本の URL、ハッシュと結果が読み出せることも確認する。
  await worker.cleanup(() => assert.fail("stale lease cleanup"));
  assert.deepEqual((await readdir(folder)).sort(), committed);
  const page = await app.inject({ url: `${path}/pages/${pageId}`, headers: auth(ACCOUNT) });
  assert.equal(page.json().body.segments[0].translatedText, "시험");
  assert.equal((await app.inject({ url: page.json().body.originalURL })).statusCode, 200);
});

test("withdrawal fences late PUT, retries partial discard and waits for prefix verification", async () => {
  const bytes = await png(17);
  const job = await create("9111", {
    kind: "FILES", files: [declaration("private.png", bytes, "image/png")],
  }, "close-race-create");
  const url = `/internal/v1/webtoon/accounts/9111/delete`;
  const headers = { "x-webtoon-lifecycle-key": LIFECYCLE };
  const operationId = "10000000-0000-0000-0000-000000000002";
  const payload = { operationId, requestedAtUtc: "2026-12-25T00:00:00Z" };
  const complete = async () => (await app.inject({ url: url + "?operationId=" + operationId, headers }))
    .json().body.complete;

  // PUT が進行中ならリース時間を過ぎても削除完了を返してはいけない。
  const response = await during("write-upload", () => put(job, bytes), async () => {
    assert.equal((await app.inject({ method: "POST", url, headers, payload })).statusCode, 202);
    time += 3 * MINUTE;
    await worker.cleanup(() => assert.fail("pending PUT must block purge"));
    assert.equal(await complete(), false);
  });
  assert.equal(response.statusCode, 404);

  // 回収失敗中と名前空間の最終消去中も状態照会ができ、空を確認するまで未完了のままとする。
  let failures = 0;
  const discard = assets.discard;
  assets.discard = async () => { throw new Error("synthetic discard failure"); };
  try {
    await worker.cleanup(() => { failures += 1; });
    assert.equal(failures, 1);
    assert.equal(await complete(), false);
  } finally {
    assets.discard = discard;
  }

  time += MINUTE;
  await during("remove", () => worker.cleanup(() => assert.fail("purge failed")), async () => {
    assert.equal(await complete(), false);
  });
  assert.equal(await complete(), true);
  assert.ok(!(await readdir(storageRoot)).includes(job.jobId));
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

test("uncertain PUT stays private, retry wins and expiry stays closed during storage failure", async () => {
  // バイト保存後の応答喪失を再現する。ジョブは未確定のため再送で別キーを使う。
  const owner = "9110";
  const bytes = await png(19);
  const job = await create(owner, {
    kind: "FILES", files: [declaration("retry.png", bytes, "image/png")],
  }, "ambiguous-create");
  const path = `${JOBS}/${job.jobId}`;
  const write = assets.write;
  assets.write = async (...args) => {
    await write(...args);
    throw new Error("synthetic lost response");
  };
  try {
    assert.ok((await put(job, bytes)).statusCode >= 500);
  } finally {
    assets.write = write;
  }
  assert.equal((await put(job, bytes)).statusCode, 204);
  await worker.cleanup(() => assert.fail("unexpected early failure"));
  assert.equal((await readdir(join(storageRoot, job.jobId))).length, 2);

  // 時間だけでは消さない。ここでは最初のファイル書き込みも完了したことを模擬側が確認済み。
  time += MINUTE;
  await worker.cleanup(() => assert.fail("unconfirmed discard"));
  assert.equal((await readdir(join(storageRoot, job.jobId))).length, 2);
  const receipt = await fixtureReceipt(pool, owner, job.jobId, { revision: job.revision });
  assert.equal(await recoverStoppedWrite(repo, receipt.intent.id, async () => receipt, () => time), true);

  // 証拠のある失敗キーだけを回収し、期限後は削除障害中も再公開しない。
  await worker.cleanup(() => assert.fail("retry discard"));
  assert.equal((await readdir(join(storageRoot, job.jobId))).length, 1);
  time += 24 * 60 * MINUTE;
  const status = async () => (await app.inject({ url: path, headers: auth(owner) })).statusCode;
  cleanupFailure = true;
  let failures = 0;
  try {
    await worker.cleanup(() => { failures += 1; });
    assert.ok(failures > 0);
    assert.equal(await status(), 410);
  } finally {
    cleanupFailure = false;
  }

  // 通常失効では削除確認から七日間 410 を保持し、その後に行を消す。
  await worker.cleanup(() => assert.fail("expired prefix"));
  assert.equal(await status(), 410);
  assert.ok(!(await readdir(storageRoot)).includes(job.jobId));
  time += 7 * 24 * 60 * MINUTE;
  await worker.cleanup(() => assert.fail("expired tombstone"));
  assert.equal(await status(), 404);
});

test("R2 discard limits deletion to the uncommitted keys and detects per-key errors", async () => {
  // バケットへ接続せず、複数キー削除が HTTP 成功でも一部失敗を返す場合を再現する。
  const job = "10000000-0000-0000-0000-000000000010";
  const object = "10000000-0000-0000-0000-000000000011";
  const client = {
    async send(command: DeleteObjectsCommand) {
      assert.deepEqual(command.input.Delete?.Objects, [{ Key: `webtoon/v1/${job}/${object}.result` }]);
      return { Errors: [{ Code: "InternalError" }] };
    },
  } as unknown as S3Client;

  // プレフィックス全体を消さず、回収記録を消さないよう例外で通知する。
  const lookup = {
    async send(command: { input: { Prefix?: string } }) {
      return command.input.Prefix
        ? { Contents: [{ Key: command.input.Prefix }] }
        : { Metadata: { "write-id": object } };
    },
  } as unknown as S3Client;
  const r2 = new R2Assets(client, "fixture", lookup, "fixture-account");
  await assert.rejects(r2.discard(job, [
    { object, kind: "result", uploadId: "fixture-upload", writeId: object },
  ]), /discard is incomplete/);
});

test("R2 rejects legacy direct writes and unidentified discard requests", async () => {
  const client = { send: async () => assert.fail("unexpected request") } as unknown as S3Client;
  const r2 = new R2Assets(client, "fixture", client, "fixture-account");

  // 旧形式に対し、識別子を推測して通常の PUT や削除を行ってはならない。
  await assert.rejects(r2.write(), /reservation required/);
  await assert.rejects(r2.discard("fixture", [{ object: "legacy", kind: "result" }]), /Missing multipart/);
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

test("only explicit OCR detachment omits the provider and keeps all security settings mandatory", () => {
  const saved = process.env;
  try {
    // 専用モードの接続情報の不足、設定漏れ、共有モードへの誤りはすべて拒否する。
    process.env = {
      WEBTOON_DATABASE_URL: "mysql://127.0.0.1/webtoon_fixture",
      WEBTOON_PUBLIC_ORIGIN: PUBLIC.origin, WEBTOON_GATEWAY_KEY: GATEWAY,
      WEBTOON_LIFECYCLE_KEY: LIFECYCLE, WEBTOON_ASSET_SIGNING_KEY: "synthetic-asset-key-fixture-0003",
    };
    assert.throws(() => readConfiguration(), /WEBTOON_OCR_EXECUTION/);
    process.env.WEBTOON_OCR_EXECUTION = "shared";
    assert.throws(() => readConfiguration(), /WEBTOON_OCR_EXECUTION/);
    process.env.WEBTOON_OCR_EXECUTION = "dedicated";
    assert.throws(() => readConfiguration(), /WEBTOON_AI_ORIGIN/);
    process.env.WEBTOON_AI_ORIGIN = "http://127.0.0.1:3001";
    assert.throws(() => readConfiguration(), /WEBTOON_AI_API_KEY/);
    process.env.WEBTOON_AI_API_KEY = "fixture-only";
    assert.equal(readConfiguration().ai?.origin.port, "3001");

    // 休止中も認証鍵の重複と R2 設定漏れでは起動させない。
    process.env.WEBTOON_OCR_EXECUTION = "disabled";
    delete process.env.WEBTOON_AI_ORIGIN;
    delete process.env.WEBTOON_AI_API_KEY;
    assert.equal(readConfiguration().ai, undefined);
    process.env.WEBTOON_ASSET_DRIVER = "r2";
    assert.throws(() => storage(), /WEBTOON_R2_ACCOUNT_ID/);
    process.env.WEBTOON_LIFECYCLE_KEY = GATEWAY;
    assert.throws(() => readConfiguration(), /must differ/);
  } finally {
    process.env = saved;
  }
});

// OCR を取り外したプロセスと専用ワーカーで同じ合成 DB と非公開ストレージを共有する。
function detachedService() {
  const links = new EpisodeLinks(new Set());
  const tickets = new Tickets(PUBLIC, Buffer.from("synthetic-asset-key-fixture-0003"));
  const jobs = new Jobs(repo, assets, tickets, links, () => time, false);
  const paused = new Worker(repo, assets, links, undefined, () => time);
  const server = createApp({
    jobs, worker: paused, resolvePrincipal: gatewayPrincipal(Buffer.from(GATEWAY)),
    lifecycleKey: Buffer.from(LIFECYCLE), allowedOrigins: new Set([FRONTEND]),
    readiness: async () => { await pool.query("SELECT 1 FROM webtoon_asset_writes LIMIT 0"); },
  });
  return { server, paused, links };
}

test("detached OCR preserves preparation, replay, signed reads and erasure until a worker returns", async (t) => {
  const owner = "9701";
  const { server, paused } = detachedService();
  t.after(() => server.close());
  const bytes = await png(35);
  const source = { kind: "FILES", files: [declaration("page.png", bytes, "image/png")] };
  const draft = await create(owner, source, "detach-create");
  const path = `${JOBS}/${draft.jobId}`;
  const ticket = draft.uploads![0]!;
  const read = async () => (await server.inject({ url: path, headers: auth(owner) })).json().body as Job;
  const submit = (target: typeof app, action: string, key: string, payload?: object, user = owner) =>
    target.inject({ method: "POST", url: path + "/" + action,
      headers: { ...auth(user), "idempotency-key": key }, payload });

  // OCR がなくてもアップロードと準備は完了する。新規開始は認証・所有者確認後、変更前に拒否する。
  assert.equal((await server.inject({
    method: "PUT", url: ticket.url, headers: ticket.headers, payload: bytes,
  })).statusCode, 204);
  assert.equal((await submit(server, "prepare", "prepare")).statusCode, 202);
  await paused.tick(signal);
  const ready = await read();
  assert.equal(ready.status, "READY");
  const pageId = ready.pages[0]!.pageId;
  const selection = { revision: ready.revision, pageIds: [pageId] };
  assert.equal((await submit(server, "start", "start", selection, OTHER)).statusCode, 404);
  const blocked = await submit(server, "start", "start", selection);
  assert.equal(blocked.statusCode, 503);
  assert.equal(blocked.json().body.errorCode, "TEMPORARILY_UNAVAILABLE");
  assert.equal((await read()).revision, ready.revision);

  // 同じキーで再接続後に受理できる。受理済み要求の再送と休止中の tick は実行回数を消費しない。
  assert.equal((await submit(app, "start", "start", selection)).statusCode, 202);
  const queued = await read();
  assert.equal((await submit(server, "start", "start", selection)).statusCode, 202);
  await paused.tick(signal);
  assert.deepEqual(await read(), queued);

  // 一時失敗を上限まで再現し、休止中の再試行が失敗状態と再送キーを保持することを調べる。
  mock.temporarilyFail.add(35);
  try {
    for (const delay of [0, 1_000, 2_000]) {
      time += delay;
      await worker.tick(signal);
    }
  } finally {
    mock.temporarilyFail.delete(35);
  }
  const failed = await read();
  assert.equal(failed.status, "FAILED");
  const retry = { ...selection, revision: failed.revision };
  assert.equal((await submit(server, "retry", "retry", retry)).statusCode, 503);
  assert.deepEqual(await read(), failed);
  assert.equal((await submit(app, "retry", "retry", retry)).statusCode, 202);
  await worker.tick(signal);
  assert.equal((await read()).status, "SUCCEEDED");

  // 結果・署名付き原本を読める一方、退会後は発行済みチケットも失効し実体回収後だけ完了する。
  const page = (await server.inject({ url: path + "/pages/" + pageId, headers: auth(owner) })).json().body;
  assert.equal(page.segments[0].translatedText, "시험");
  assert.equal((await server.inject({ url: page.originalURL })).statusCode, 200);
  const url = `/internal/v1/webtoon/accounts/${owner}/delete`;
  const payload = { operationId: randomUUID(), requestedAtUtc: "2026-12-26T00:00:00Z" };
  const headers = { "x-webtoon-lifecycle-key": LIFECYCLE };
  assert.equal((await server.inject({ method: "POST", url, payload })).statusCode, 404);
  const closed = await server.inject({ method: "POST", url, payload, headers });
  assert.equal(closed.statusCode, 202);
  assert.equal(closed.json().body.complete, false);
  assert.equal((await server.inject({ url: page.originalURL })).statusCode, 404);
  await paused.cleanup(() => assert.fail("cleanup without OCR"));
  const status = await server.inject({ url: url + "?operationId=" + payload.operationId, headers });
  assert.equal(status.json().body.complete, true);
  assert.ok(!(await readdir(storageRoot)).includes(draft.jobId));
});

test("preparation bypasses a full OCR queue and rechecks a stale candidate before claiming", async (t) => {
  const owner = "9702";
  const { server, paused, links } = detachedService();
  t.after(() => server.close());

  // 先頭 16 件を別の合成所有者の実行待ちにする。期限切れ実行権の再取得も休止中は禁止する。
  const ids = Array.from({ length: 16 }, () => randomUUID());
  await repo.account(owner, { create: true }, async (tx) => {
    for (const id of ids) {
      await tx.insert({
        id, owner, sourceKind: "FILES", sourceLanguage: "ja", targetLanguage: "ko",
        revision: 2, status: id === ids[0] ? "RUNNING" : "QUEUED", workAt: time - 1, expiresAt: time + MINUTE,
        uploadExpiresAt: time, inputs: [], inputIssues: [], prepareAttempts: 1,
        pages: [{ id: randomUUID(), objectId: randomUUID(), fileName: "q.png", order: 0,
          state: id === ids[0] ? "RUNNING" : "PENDING", attempt: 1, nextRun: time - 1, leaseUntil: time - 1 }],
      });
    }
  });
  const first = (await repo.work(time))[0]!;
  assert.equal(first.owner, owner);
  assert.equal((await repo.work(time)).length, 16);

  // 検索と取得の間に状態が変わった場合を、古い候補を返すストアで再現する。
  class StaleRepository extends Repository {
    // 一覧取得時のスナップショットを返し、取引内での再検査を独立に確認する。
    override async work() { return [first]; }
  }
  const stale = new Worker(new StaleRepository(pool), assets, links, undefined, () => time);
  await stale.tick(signal);
  const unchanged = await repo.account(owner, {}, (tx) => tx.job(first.jobId));
  assert.equal(unchanged.revision, 2);
  assert.equal(unchanged.pages[0]!.attempt, 1);

  // 通常の準備が SQL の件数制限で隠れず進行し、予約済み OCR の取消も利用できる。
  const bytes = await png(37);
  const files = [declaration("p.png", bytes, "image/png")];
  const draft = await create("9703", { kind: "FILES", files }, "queue-create");
  const ticket = draft.uploads![0]!;
  assert.equal((await server.inject({
    method: "PUT", url: ticket.url, headers: ticket.headers, payload: bytes,
  })).statusCode, 204);
  const path = JOBS + "/" + draft.jobId;
  assert.equal((await server.inject({
    method: "POST", url: path + "/prepare", headers: { ...auth("9703"), "idempotency-key": "prepare" },
  })).statusCode, 202);
  const eligible = await repo.work(time, true);
  assert.ok(eligible.some((item) => item.jobId === draft.jobId));
  assert.ok(eligible.every((item) => item.owner !== owner));
  await paused.tick(signal);
  const ready = await server.inject({ url: path, headers: auth("9703") });
  assert.equal(ready.json().body.status, "READY");
  const cancel = await server.inject({
    method: "POST", url: `${JOBS}/${first.jobId}/cancel`,
    headers: { ...auth(owner), "idempotency-key": "queue-cancel" },
  });
  assert.equal(cancel.statusCode, 202);
  assert.equal(cancel.json().body.status, "CANCELLED");
});
