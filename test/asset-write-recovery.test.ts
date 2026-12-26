import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { Readable } from "node:stream";
import { after, before, test } from "node:test";
import { isMainThread, parentPort, workerData, Worker as Writer } from "node:worker_threads";
import mysql, { type RowDataPacket } from "mysql2/promise";
import { Repository } from "../src/adapters/mysql/job-store.js";
import { fixtureReceipt } from "./write-receipt.js";
import { publishAssets, recoverStoppedWrite } from "../src/jobs/asset-writes.js";
import type { AccountOptions, AccountTransaction } from "../src/jobs/job-store.js";
import { DAY, MINUTE } from "../src/jobs/model.js";
import { StoppedWriteError, type AssetStorage } from "../src/jobs/ports.js";
import { Jobs } from "../src/jobs/service.js";
import { Worker } from "../src/jobs/worker.js";

const start = 1_800_000_000_000;
const links = { canonical: unused, acquire: unused, prepare: unused };
const tickets = { issue: () => "fixture", verify: () => {} };
type Upload = { id: string; ticket: string };
type Pending = { job: string; object: string };
type Intent = RowDataPacket & { discard_at: number | string | null; objects_json: unknown };

// この検査では OCR、外部リンク、実ストレージの読み取りを許可しない。
function unused(): never {
  throw new Error("unexpected dependency");
}

// 親と書き込みスレッドの接続先を同じ使い捨て専用 DB に限定する。
function fixturePool() {
  assert.equal(process.env.WEBTOON_RECOVERY_FIXTURE, "fresh-isolated");
  const db = new URL(process.env.WEBTOON_TEST_DATABASE_URL ?? "file:///missing");
  assert.equal(db.protocol, "mysql:");
  assert.equal(db.hostname, "127.0.0.1");
  assert.equal(db.pathname, "/webtoon_fixture");
  assert.ok(db.port && !db.search && !db.hash);
  return mysql.createPool({ uri: db.toString(), connectionLimit: 2 });
}

// サーバー側の反映と呼び出し元への応答を独立に制御する。削除はその時点の実体だけに作用する。
function storage(write: AssetStorage["write"]) {
  const visible = new Map<string, string>();
  const assets: AssetStorage = {
    write, read: unused,
    async discard(job, keys) {
      for (const key of keys) {
        assert.equal(key.kind, "upload");
        if (visible.get(key.object) === job) visible.delete(key.object);
      }
    },
    async removeJob(job) {
      for (const [object, ownerJob] of visible) {
        if (ownerJob === job) visible.delete(object);
      }
    },
  };
  return { assets, visible };
}

// 本物のアップロード処理で予約・公開・後始末を通す。画像解析は起動しない。
function upload(jobs: Jobs, target: Upload) {
  return jobs.upload(target.id, target.ticket, {}, "image/png", Readable.from([Buffer.of(1)]));
}

// DB 確定直後にだけ応答喪失を注入する。トランザクション自体は通常の実装で実行する。
class LostReply extends Repository {
  armed = false;

  override async account<T>(
    owner: string, options: AccountOptions, action: (tx: AccountTransaction) => Promise<T>,
  ): Promise<T> {
    const result = await super.account(owner, options, action);
    if (this.armed) {
      this.armed = false;
      throw new Error("lost commit reply");
    }
    return result;
  }
}

const pool = fixturePool();

// テストごとに時計とストレージを分け、公開された物理キーとチケットを区別する。
async function draft(owner: string, repo: Repository, assets: AssetStorage) {
  let time = start;
  const now = () => time;
  const jobs = new Jobs(repo, assets, tickets, links, now);
  const worker = new Worker(repo, assets, links, { translate: unused }, now);
  const { jobId: id } = await jobs.create(owner, randomUUID(), {
    sourceLanguage: "ja", targetLanguage: "ko", source: {
      kind: "FILES", files: [{ clientFileId: "a.png", fileName: "a.png", contentType: "image/png", sizeBytes: 1 }],
    },
  });
  const input = () => repo.account(owner, {}, async (tx) => (await tx.job(id)).inputs[0]!);
  const ticket = (await input()).objectId;

  // 退会照会は同じ操作 ID に固定し、走査中に発生した失敗の見落としを防ぐ。
  const operationId = randomUUID();
  return {
    id, input, operationId,
    send: () => upload(jobs, { id, ticket }),
    target: { id, ticket },
    close: () => jobs.closeAccount(owner, { operationId, requestedAtUtc: new Date(now()).toISOString() }),
    complete: () => jobs.accountCleanupComplete(owner, operationId),
    advance(offset: number) { time = start + offset; },
    // 仮想時刻を進め、失敗の集約通知もテストの失敗に変換する。
    async scan(offset: number) {
      time = start + offset;
      await worker.cleanup(() => assert.fail("cleanup error"));
    },
    // 未公開キーが追跡されているか、対象ジョブに絞って直接照合する。
    async intents() {
      const [rows] = await pool.execute<Intent[]>(
        "SELECT discard_at, objects_json FROM webtoon_asset_writes WHERE job_id = ?", [id],
      );
      return rows;
    },
  };
}

if (!isMainThread) {
  // 予約が確定し、模擬ストレージが要求を受け取った時点で停止する。親だけが強制終了を行う。
  const { assets } = storage(async (job, object) => {
    parentPort!.postMessage({ job, object });
    await once(parentPort!, "never");
  });
  await upload(new Jobs(new Repository(pool), assets, tickets, links, () => start), workerData);
  assert.fail("writer unexpectedly completed");
} else {
  before(async () => {
    // ワーカーは期限切れ候補を全件から選ぶため、既存データが一行でもあれば中止する。
    const [[row]] = await pool.query<RowDataPacket[]>(
      "SELECT (SELECT COUNT(*) FROM webtoon_accounts) + (SELECT COUNT(*) FROM webtoon_jobs) " +
      "+ (SELECT COUNT(*) FROM webtoon_asset_writes) + (SELECT COUNT(*) FROM webtoon_idempotency) AS n",
    );
    assert.equal(Number(row?.n), 0);
  });
  after(async () => { await pool.end(); });

  test("writer termination keeps a durable withdrawal fence even after a late commit", async () => {
    const { assets, visible } = storage(unused);
    const job = await draft("9701", new Repository(pool), assets);
    const writer = new Writer(new URL(import.meta.url), { workerData: job.target });
    let accepted: Pending;
    try {
      const [message] = await once(writer, "message", { signal: AbortSignal.timeout(15_000) });
      accepted = message;
      assert.equal(accepted.job, job.id);
    } finally {
      await writer.terminate();
    }

    // finally を実行できないまま終了した試行のキーが、退会後も予約に残ることを確認する。
    await job.close();
    await job.scan(MINUTE);
    assert.equal(await job.complete(), false);
    visible.set(accepted.object, accepted.job);
    await job.scan(8 * DAY);
    const rows = await job.intents();
    assert.equal(rows.length, 1);
    assert.equal(rows[0]!.discard_at, null);
    const keys = rows[0]!.objects_json;
    assert.deepEqual(typeof keys === "string" ? JSON.parse(keys) : keys, [{ object: accepted.object, kind: "upload" }]);
    assert.equal(visible.get(accepted.object), job.id);
    assert.equal(await job.complete(), false);
  });

  test("loss of the reservation COMMIT reply leaves a fence even without a PUT", async () => {
    const repo = new LostReply(pool);
    let puts = 0;
    const { assets } = storage(async () => { puts += 1; });
    const owner = "9704";
    const job = await draft(owner, repo, assets);

    // 予約の確定直後に例外を返す。外側の finally に入る前なので、送信がなくても予約が残る。
    repo.armed = true;
    await assert.rejects(publishAssets(repo, assets, {
      owner, id: job.id, now: () => start,
      writes: [{ kind: "upload", object: randomUUID(), bytes: Buffer.of(1) }],
      authorize: () => true, apply: unused,
    }), /lost commit reply/);
    assert.equal(puts, 0);
    await job.close();
    await job.scan(2 * MINUTE);
    assert.deepEqual((await job.intents()).map((row) => row.discard_at), [null]);
    assert.equal(await job.complete(), false);
  });

  test("published bytes survive loss of the publication COMMIT reply", async () => {
    const repo = new LostReply(pool);
    const { assets, visible } = storage(async (id, object): Promise<void> => {
      visible.set(object, id);
      repo.armed = true;
    });
    const job = await draft("9702", repo, assets);

    // 公開済み予約を finally が再登録せず、同一内容の再送も別の PUT を起こさない。
    await assert.rejects(job.send(), /lost commit reply/);
    const committed = await job.input();
    assert.ok(committed.sha256);
    await job.send();
    await job.scan(2 * MINUTE);
    assert.deepEqual(await job.intents(), []);
    assert.deepEqual([...visible], [[committed.objectId, job.id]]);
    assert.equal((await job.input()).objectId, committed.objectId);
  });

  test("withdrawal cannot report completion before a delayed provider commit", async (t) => {
    let pending: Pending | undefined;
    const { assets, visible } = storage(async (job, object) => {
      pending = { job, object };
      throw new Error("client timed out before commit");
    });
    const repo = new Repository(pool);
    const job = await draft("9703", repo, assets);

    // 失敗応答を先に返し、回収と空の確認が済み得る時刻まで反映を保留する。
    await assert.rejects(job.send(), /client timed out/);
    assert.ok(pending);
    assert.equal(pending.job, job.id);
    await job.close();
    await job.scan(MINUTE - 1);
    assert.equal(await job.complete(), false);
    await job.scan(MINUTE);
    const early = await job.complete();
    const tracked = (await job.intents()).length;

    // 次の走査までに遅れて実体が現れる。失敗時にも早期完了と参照消失を併記する。
    job.advance(MINUTE + 1_000);
    visible.set(pending.object, pending.job);
    await job.scan(MINUTE + 1_000);
    await job.scan(3 * MINUTE);
    const complete = await job.complete();
    const remains = visible.has(pending.object);
    t.diagnostic(JSON.stringify({ early, tracked, complete, remains }));
    assert.equal(early, false, "withdrawal completed while the provider could still commit");
    assert.equal(tracked, 1, "lost the unresolved intent before the provider commit");
    assert.equal(complete, false);
    assert.equal(remains, true);

    // ここで初めて送信元の停止と全送信終了を検証した記録を与える。復旧自体は削除完了ではない。
    const receipt = await fixtureReceipt(pool, "9703", job.id, { deletionId: job.operationId });
    const recover = () => recoverStoppedWrite(repo, receipt.intent.id, async () => receipt, () => start + 3 * MINUTE);
    const results = await Promise.all([recover(), recover()]);
    assert.equal(results.filter(Boolean).length, 1);
    assert.equal(await job.complete(), false);
    await job.scan(3 * MINUTE);
    assert.equal(visible.size, 0);
    assert.deepEqual(await job.intents(), []);
    assert.equal(await job.complete(), true);
    assert.equal(await recover(), false);
  });

  test("only a proven stopped write is automatically eligible for discard", async () => {
    const repo = new Repository(pool);
    const { assets, visible } = storage(async (id, object): Promise<void> => {
      visible.set(object, id);
      throw new StoppedWriteError(new Error("local storage operation ended"));
    });
    const job = await draft("9705", repo, assets);

    // 失敗を成功として公開しない。終了が確実なら転送先の残骸だけをその場で回収できる。
    await assert.rejects(job.send(), StoppedWriteError);
    assert.equal((await job.input()).sha256, undefined);
    assert.equal(visible.size, 1);
    assert.equal(Number((await job.intents())[0]!.discard_at), start);
    await job.scan(0);
    assert.equal(visible.size, 0);
    assert.deepEqual(await job.intents(), []);
  });

  test("recovery rejects incomplete, mismatched and stale evidence across withdrawal", async () => {
    const repo = new Repository(pool);
    const owner = "9706";
    const { assets } = storage(async () => { throw new Error("unknown"); });
    const job = await draft(owner, repo, assets);
    await assert.rejects(job.send(), /unknown/);
    const active = await fixtureReceipt(pool, owner, job.id, { revision: 1 });
    const { intent } = active;
    const recover = (record?: typeof active) =>
      recoverStoppedWrite(repo, intent.id, async () => record, () => start);

    // 対象の版、時刻、ID、キー、終了証拠を一つずつ崩しても回収許可を出さない。
    assert.equal(await recover(), false);
    for (const record of [
      { ...active, writerFenced: false }, { ...active, allRequestsTerminal: false },
      { ...active, recordId: "" }, { ...active, target: { revision: 2 } },
      { ...active, intent: { ...intent, id: randomUUID() } },
      { ...active, intent: { ...intent, revision: 2 } },
      { ...active, intent: { ...intent, startedAt: start + 1 } },
      { ...active, intent: { ...intent, keys: [{ ...intent.keys[0]!, object: randomUUID() }] } },
    ]) assert.equal(await recover(record), false);

    // 確認直後の退会では旧版の証拠を拒否し、別の所有者や退会操作との混同も拒否する。
    await job.close();
    assert.equal(await recover(active), false);
    const closed = { ...active, target: { deletionId: job.operationId } };
    assert.equal(await recover({ ...closed, target: { deletionId: randomUUID() } }), false);
    assert.equal(await recover({ ...closed, intent: { ...intent, jobId: randomUUID() } }), false);
    const other = await draft("9716", repo, assets);
    await other.close();
    assert.equal(await recover({
      ...closed, target: { deletionId: other.operationId }, intent: { ...intent, owner: "9716" },
    }), false);
    assert.deepEqual((await job.intents()).map((row) => row.discard_at), [null]);

    // 現在の退会を照合した証拠だけを受け付け、既に空のキーも冪等に処理する。
    assert.equal(await recover(closed), true);
    await job.scan(0);
    assert.equal(await job.complete(), true);
  });

  test("publication and recovery cannot consume the same reservation", async () => {
    const repo = new Repository(pool);
    const owner = "9707";
    const { assets, visible } = storage(async (id, object): Promise<void> => {
      visible.set(object, id);
      throw new Error("unknown");
    });
    const job = await draft(owner, repo, assets);
    await assert.rejects(job.send(), /unknown/);
    const receipt = await fixtureReceipt(pool, owner, job.id, { revision: 1 });
    const key = receipt.intent.keys[0]!.object;

    // 公開と復旧の DB 競合を両方の順序で許し、先に確定した側だけが予約を消費することを検査する。
    const publish = () => repo.account(owner, {}, async (tx) => {
      const current = await tx.job(job.id);
      await tx.consume(current, receipt.intent.id);
      current.inputs[0]!.objectId = key;
      await tx.save(current);
    });
    const recover = () => recoverStoppedWrite(repo, receipt.intent.id, async () => receipt, () => start);
    const [publication, recovery] = await Promise.allSettled([publish(), recover()]);
    if (recovery.status === "rejected") throw recovery.reason;
    const published = publication.status === "fulfilled";
    if (publication.status === "rejected") assert.equal(publication.reason.code, "STATE_CONFLICT");
    assert.equal(recovery.value, !published);

    // 公開が勝ったキーを消さず、復旧が勝ったキーを後から公開させない。
    await job.scan(0);
    assert.equal(visible.has(key), published);
    assert.equal((await job.input()).objectId === key, published);
    assert.deepEqual(await job.intents(), []);
    assert.equal(await recover(), false);
  });

  test("a partial batch stays fenced and a referenced object prevents recovery", async () => {
    const repo = new Repository(pool);
    const owner = "9708";
    let count = 0;
    const { assets, visible } = storage(async (id, object): Promise<void> => {
      visible.set(object, id);
      if (++count === 2) throw new Error("lost second reply");
    });
    const job = await draft(owner, repo, assets);
    const writes = [1, 2, 3].map((value) => ({
      kind: "upload" as const, object: randomUUID(), bytes: Buffer.of(value),
    }));
    await assert.rejects(publishAssets(repo, assets, {
      owner, id: job.id, now: () => start, writes, authorize: () => true, apply: unused,
    }), /lost second reply/);
    assert.equal(count, 2);
    const receipt = await fixtureReceipt(pool, owner, job.id, { revision: 1 });
    assert.equal(receipt.intent.keys.length, 3);

    // 一部の証拠で予約全体を消せない。状態 JSON が対象キーを参照する矛盾も保留する。
    const partial = { ...receipt, intent: { ...receipt.intent, keys: receipt.intent.keys.slice(0, 2) } };
    const recover = (record: typeof receipt) =>
      recoverStoppedWrite(repo, receipt.intent.id, async () => record, () => start);
    assert.equal(await recover(partial), false);
    await repo.account(owner, {}, async (tx) => {
      const current = await tx.job(job.id);
      current.inputs[0]!.objectId = writes[0]!.object;
      await tx.save(current);
    });
    assert.equal(await recover(receipt), false);
    await job.scan(3 * MINUTE);
    assert.equal(visible.size, 2);
    assert.equal((await job.intents())[0]!.discard_at, null);
  });
}
