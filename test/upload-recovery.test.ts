import assert from "node:assert/strict";
import { test, type TestContext } from "node:test";
import Fastify from "fastify";

import { registerErrorResponses } from "../src/http/response.js";
import type { AccountTransaction, JobStore } from "../src/jobs/job-store.js";
import { JOBS, MINUTE, type Job } from "../src/jobs/model.js";
import { registerJobRoutes } from "../src/jobs/routes.js";
import { Jobs } from "../src/jobs/service.js";

const source = {
  sourceLanguage: "ja", targetLanguage: "ko",
  source: {
    kind: "FILES",
    files: [{ clientFileId: "page", fileName: "page.png", sizeBytes: 1, contentType: "image/png" }],
  },
};

// 送受信の境界を HTTP で検査する。DB の枠集計は別の MySQL 統合試験に任せる。
async function fixture(t: TestContext) {
  const app = Fastify();
  t.after(() => app.close());
  const owner = "9001";
  const rows = new Map<string, Job>();
  const started = Date.UTC(2026, 11, 21);
  let now = started;
  let interrupted = 0;

  // アカウント操作だけを代替し、外部ストレージや外部リンクに到達すると失敗にする。
  const unused = (): never => { throw new Error("Unexpected external call"); };
  const tx: AccountTransaction = {
    deleted: false,
    job: async (id) => rows.get(id) ?? unused(),
    insert: async (job) => { rows.set(job.id, job); },
    save: async (job) => { rows.set(job.id, job); },
    openJobIds: async () => [...rows.keys()],
    replay: async () => undefined,
    remember: async () => undefined,
    reserve: unused, consume: unused, releaseUnpublished: unused, canPurge: unused,
    close: unused, hasJobs: unused, remove: unused,
  };
  const store: JobStore = {
    account: async (id, _options, run) => {
      assert.equal(id, owner);
      return run(tx);
    },
    wakeMultipart: unused, claimMultipart: unused,
    discarded: unused, settleDiscard: unused,
    work: unused, cleanup: unused, ownerOf: unused,
  };
  const jobs = new Jobs(
    store,
    { write: unused, read: unused, discard: unused, removeJob: unused },
    { issue: () => "https://example.invalid/upload", verify: unused },
    { canonical: unused, prepare: unused, acquire: unused },
    () => now,
  );

  // 実際のスキーマとエラー応答を登録し、取消が確定したときだけ中断通知を数える。
  registerErrorResponses(app);
  await registerJobRoutes(app, {
    jobs, worker: { interrupt: () => { interrupted += 1; } },
    resolvePrincipal: (request) => request.headers["x-fixture"] === "ok" ? owner : null,
  });
  let sequence = 0;
  const post = (url: string, payload?: object) => app.inject({
    method: "POST", url, payload,
    headers: { "x-fixture": "ok", "idempotency-key": "fixture-" + (++sequence) },
  });
  const create = () => post(JOBS, source);
  return {
    app, rows, post, create, interrupts: () => interrupted,
    elapse: (minutes: number) => { now = started + minutes * MINUTE; },
  };
}

test("14, 15 and 16 minutes distinguish incomplete, expired and already uploaded pages", async (t) => {
  // 未完了と全件受信済みの二つを同じ時計で比較する。
  const f = await fixture(t);
  const first = (await f.create()).json().body;
  const full = (await f.create()).json().body;
  f.rows.get(full.jobId)!.inputs[0]!.sha256 = "saved";
  const prepare = () => f.post(`${JOBS}/${first.jobId}/prepare`);

  // 境界の直前と一致時を検証する。
  f.elapse(14);
  assert.equal((await prepare()).json().body.errorCode, "UPLOAD_INCOMPLETE");
  f.elapse(15);
  assert.equal((await prepare()).json().body.errorCode, "UPLOAD_TICKET_EXPIRED");

  // 署名が切れても保存済みのページは準備に進める。
  f.elapse(16);
  const prepared = await f.post(`${JOBS}/${full.jobId}/prepare`);
  assert.equal(prepared.statusCode, 202);
  assert.equal(prepared.json().body.status, "PREPARING");
});

test("a stale restart must not interrupt a completed upload or a preparing job", async (t) => {
  // 同じ画面で再開する前に別タブで保存が完了する。
  const f = await fixture(t);
  const { jobId, uploadComplete } = (await f.create()).json().body;
  const discard = () => f.post(`${JOBS}/${jobId}/cancel`, { ifIncomplete: true });
  f.rows.get(jobId)!.inputs[0]!.sha256 = "saved";

  // 最後の PUT の後と prepare の後でそれぞれ取消を試す。
  const afterUpload = await discard();
  await f.post(`${JOBS}/${jobId}/prepare`);
  const afterPrepare = await discard();

  // 不正な条件は通常の取消に降格させない。
  assert.equal(uploadComplete, false);
  assert.equal(afterUpload.statusCode, 409);
  assert.equal(afterPrepare.statusCode, 409);
  assert.equal((await f.post(`${JOBS}/${jobId}/cancel`, { ifIncomplete: false })).statusCode, 400);
  assert.equal(f.interrupts(), 0);
  assert.equal(f.rows.get(jobId)?.status, "PREPARING");
});

test("a confirmed discard cancels only the incomplete draft", async (t) => {
  // 実行前に二つの下書きを作る。
  const f = await fixture(t);
  const draft = (await f.create()).json().body;
  const other = (await f.create()).json().body;

  // 取消が受理された作業だけに中断通知が届く。
  const reply = await f.post(`${JOBS}/${draft.jobId}/cancel`, { ifIncomplete: true });

  assert.equal(reply.statusCode, 202);
  assert.equal(reply.json().body.status, "CANCELLED");
  assert.equal(f.interrupts(), 1);
  assert.equal(f.rows.get(other.jobId)?.status, "AWAITING_UPLOAD");
});

test("a fifth draft is accepted and only the owner gets the recovery links at quota", async (t) => {
  // 所有者の枠を四件使用して五件目と六件目を比較する。
  const f = await fixture(t);
  for (let index = 0; index < 4; index++) await f.create();

  const fifth = await f.create();
  const sixth = await f.create();
  const denied = await f.app.inject({ method: "POST", url: JOBS, payload: source });

  // 429 には ID 以外の原本情報を含めず、認証に失敗した場合には ID も返さない。
  assert.equal(fifth.statusCode, 201);
  assert.equal(sixth.statusCode, 429);
  assert.equal(sixth.json().body.errorCode, "QUOTA_EXCEEDED");
  assert.deepEqual(sixth.json().body.openJobIds, [...f.rows.keys()]);
  assert.doesNotMatch(sixth.body, /page\.png|example\.invalid/);
  assert.equal(denied.statusCode, 401);
  assert.equal(denied.json().body.openJobIds, undefined);
});
