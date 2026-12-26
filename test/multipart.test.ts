import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { Readable } from "node:stream";
import { after, before, test } from "node:test";
import { S3Client, S3ServiceException } from "@aws-sdk/client-s3";
import mysql, { type RowDataPacket } from "mysql2/promise";
import { Repository } from "../src/adapters/mysql/job-store.js";
import { R2Assets } from "../src/adapters/storage/r2-assets.js";
import { publishAssets } from "../src/jobs/asset-writes.js";
import { MINUTE } from "../src/jobs/model.js";
import { hash } from "../src/jobs/asset-content.js";
import { png, zip } from "./fixture.js";
import type { AssetStorage, UploadKey } from "../src/jobs/ports.js";
import { Jobs } from "../src/jobs/service.js";
import { Worker } from "../src/jobs/worker.js";

const bucket = "synthetic-bucket";
const links = { canonical: unused, prepare: unused, acquire: unused };
const time = 1_800_000_000_000;
const body = Buffer.of(7);
let pool: mysql.Pool;

// 外部モデル、公開 API、実バケットに到達する必要はない。
function unused(): never {
  throw new Error("Unexpected dependency");
}

before(async () => {
  assert.equal(process.env.WEBTOON_MULTIPART_FIXTURE, "fresh-isolated");
  const url = new URL(process.env.WEBTOON_TEST_DATABASE_URL ?? "file:///missing");
  assert.equal(url.protocol, "mysql:");
  assert.equal(url.hostname, "127.0.0.1");
  assert.equal(url.pathname, "/webtoon_fixture");
  assert.ok(url.port && !url.search && !url.hash);

  // 全体走査が他の試験を拾わないよう、新しい専用 DB のみを使用する。
  pool = mysql.createPool({ uri: url.toString(), connectionLimit: 2 });
  const [[row]] = await pool.query<RowDataPacket[]>(
    "SELECT (SELECT COUNT(*) FROM webtoon_accounts) + (SELECT COUNT(*) FROM webtoon_jobs) " +
    "+ (SELECT COUNT(*) FROM webtoon_asset_writes) + (SELECT COUNT(*) FROM webtoon_idempotency) AS n",
  );
  assert.equal(Number(row?.n), 0);
});
after(async () => { await pool?.end(); });

type Command = {
  input: {
    Key?: string; Bucket: string; UploadId?: string; Metadata?: Record<string, string>;
    Prefix?: string; Delete?: { Objects: { Key: string }[] }; PartNumber?: number;
    IfNoneMatch?: string; Body?: Buffer; MultipartUpload?: { Parts: { PartNumber: number; ETag: string }[] };
  };
};
type Entry = { key: string; id: string; data?: Buffer };

// 実 SDK と同じ例外型で、エラー名と HTTP ステータスを別々に制御する。
function failure(name: string, status: number) {
  return new S3ServiceException({ name, $fault: "client", $metadata: { httpStatusCode: status }, message: name });
}

/** 単一確定・中断・遅延応答を再現する。保存済みと転送中のデータを別々に追跡する。 */
class Bucket {
  readonly uploads = new Map<string, Entry>();
  readonly objects = new Map<string, Entry>();
  readonly calls: string[] = [];
  readonly client = this as unknown as S3Client;
  readonly account = randomUUID();
  onPart?: (id: string, entry: Entry) => Promise<void>;
  beforeCreateReply?: () => Promise<void>;
  onDelete?: () => void;
  mode = "ok";
  probe = "gone";
  deferred?: string;

  // 新しいアダプターを作っても、模擬バケットと保存済みのアップロード ID は維持する。
  adapter() {
    return new R2Assets(this.client, bucket, this.client, this.account);
  }

  // 確定済み・中断済みの uploadId では遅れて届いた要求を拒否する。
  commit(id: string) {
    const upload = this.uploads.get(id);
    if (!upload) throw failure("NoSuchUpload", 404);
    assert.ok(upload.data);
    assert.ok(!this.objects.has(upload.key));
    this.objects.set(upload.key, upload);
    this.uploads.delete(id);
  }

  // SDK コマンドを模擬し、各経路が送信する要求数と内容を記録する。
  async send(command: Command) {
    const name = command.constructor.name.replace(/Command$/, "");
    this.calls.push(name);
    const input = command.input;
    assert.equal(input.Bucket, bucket);
    const key = input.Key!;
    const id = input.UploadId!;
    const entry = this.uploads.get(id);
    if (entry) assert.equal(entry.key, key);
    switch (name) {
      case "CreateMultipartUpload": {
        const uploadId = randomUUID();
        assert.ok(input.Metadata?.["write-id"]);
        assert.equal(input.Body, undefined);
        this.uploads.set(uploadId, { key, id: input.Metadata!["write-id"]! });
        await this.beforeCreateReply?.();
        return { UploadId: uploadId, Bucket: bucket, Key: key };
      }
      case "UploadPart": {
        assert.equal(input.PartNumber, 1);
        assert.ok(entry);
        await this.onPart?.(id, entry);
        if (!this.uploads.has(id)) throw failure("NoSuchUpload", 404);
        entry.data = input.Body;
        if (this.mode === "part-loss") throw new Error("part response lost");
        return this.mode === "no-etag" ? {} : { ETag: "part-etag" };
      }
      case "CompleteMultipartUpload":
        assert.equal(input.IfNoneMatch, "*");
        assert.deepEqual(input.MultipartUpload?.Parts, [{ PartNumber: 1, ETag: "part-etag" }]);
        if (this.mode === "late") {
          this.deferred = id;
          throw new Error("pending completion");
        }
        this.commit(id);
        if (this.mode === "committed") throw new Error("completion response lost");
        return { Bucket: bucket, Key: key, ETag: "final-etag" };
      case "AbortMultipartUpload":
        if (this.probe === "denied") throw failure("AccessDenied", 403);
        if (this.probe !== "active") this.uploads.delete(id);
        return {};
      case "ListParts":
        if (this.probe === "ambiguous") throw failure("NotFound", 404);
        if (this.probe === "wrong-code") throw failure("NoSuchUpload", 403);
        if (entry) return { Parts: [] };
        throw failure("NoSuchUpload", 404);
      case "ListObjectsV2": {
        const keys = [...this.objects.keys()].filter((item) => item.startsWith(input.Prefix!));
        return { IsTruncated: false, KeyCount: keys.length, Contents: keys.map((Key) => ({ Key })) };
      }
      case "HeadObject":
        return { Metadata: { "write-id": this.objects.get(key)?.id } };
      case "GetObject": {
        const data = this.objects.get(key)!.data!;
        return { ContentLength: data.length, Body: { transformToWebStream: () => Readable.toWeb(Readable.from([data])) } };
      }
      case "DeleteObjects":
        this.onDelete?.();
        for (const item of input.Delete!.Objects) this.objects.delete(item.Key);
        return {};
      default:
        throw new Error("unexpected command " + name);
    }
  }
}

// 試験ごとの所有者・バケットを使い、プロセス再起動後の清掃は新しいオブジェクトだけで行う。
async function fixture(owner: string) {
  const remote = new Bucket();
  const assets = remote.adapter();
  const repo = new Repository(pool);
  let clock = time;
  const now = () => clock;
  const jobs = new Jobs(repo, assets, { issue: () => "fixture", verify: () => {} }, links, now);
  const { jobId: id } = await jobs.create(owner, randomUUID(), {
    sourceLanguage: "ja", targetLanguage: "ko", source: {
      kind: "FILES", files: [{ clientFileId: "a", fileName: "a.png", contentType: "image/png", sizeBytes: 1 }],
    },
  });
  const input = () => repo.account(owner, {}, async (tx) => (await tx.job(id)).inputs[0]!);
  const ticket = (await input()).objectId;
  const operationId = randomUUID();

  // 本文を送る時点で別接続から確認できる転送識別子だけを有効とする。
  async function pending() {
    const [rows] = await pool.execute<RowDataPacket[]>(
      "SELECT objects_json, discard_at, fenced FROM webtoon_asset_writes WHERE job_id = ?", [id],
    );
    return rows;
  }
  remote.onPart = async (uploadId, entry) => {
    const rows = await pending();
    const durable = rows.flatMap((row) => typeof row.objects_json === "string"
      ? JSON.parse(row.objects_json) as UploadKey[] : row.objects_json as UploadKey[]);
    assert.ok(durable.some((key) => key.uploadId === uploadId && key.writeId === entry.id &&
      entry.key === `webtoon/v1/${id}/${key.object}.${key.kind}`));
  };

  return {
    owner, repo, remote, assets, id, input, pending,
    send: () => jobs.upload(id, ticket, {}, "image/png", Readable.from([body])),
    close: () => jobs.closeAccount(owner, { operationId, requestedAtUtc: new Date(time).toISOString() }),
    complete: () => jobs.accountCleanupComplete(owner, operationId),
    // 再走査のたびに新しい Worker と DB アダプターに置き換える。
    async restart(offset = 0, storage = remote.adapter()) {
      clock = time + offset;
      let failures = 0;
      const worker = new Worker(new Repository(pool), storage, links, { translate: unused }, now);
      await worker.cleanup(() => { failures += 1; });
      return failures;
    },
  };
}

test("persist IDs before data, count requests and read old and new objects", async (t) => {
  const f = await fixture("9801");
  await f.send();
  await f.send();
  assert.deepEqual(f.remote.calls, ["CreateMultipartUpload", "UploadPart", "CompleteMultipartUpload"]);
  t.diagnostic(JSON.stringify({ normalWrite: f.remote.calls.slice() }));
  assert.deepEqual(await f.pending(), []);

  // 同じ GET で既存のメタデータなしオブジェクトと確定済みアップロードを読む。
  const key = (await f.input()).objectId;
  assert.deepEqual(await f.assets.read(f.id, key, "upload"), body);
  const old = randomUUID();
  const path = `webtoon/v1/${f.id}/${old}.original`;
  f.remote.objects.set(path, { key: path, id: "", data: body });
  assert.deepEqual(await f.assets.read(f.id, old, "original"), body);
  await f.close();
  assert.equal(await f.restart(), 0);
  assert.equal(await f.complete(), true);
  assert.equal(f.remote.objects.size, 0);
});

test("creation response loss before reservation leaves only an empty session", async () => {
  const f = await fixture("9802");
  f.remote.beforeCreateReply = async () => { throw new Error("creation lost"); };
  await assert.rejects(f.send(), /creation lost/);
  assert.deepEqual(f.remote.calls, ["CreateMultipartUpload"]);
  assert.equal(f.remote.uploads.size, 1);
  assert.equal([...f.remote.uploads.values()][0]!.data, undefined);
  assert.deepEqual(await f.pending(), []);

  // 応答が戻る前の退会でもパートを送らず、取得できた空の ID だけを停止する。
  f.remote.beforeCreateReply = f.close;
  await assert.rejects(f.send());
  assert.deepEqual(f.remote.calls.slice(1), ["CreateMultipartUpload", "AbortMultipartUpload"]);
  assert.equal(await f.restart(), 0);
  assert.equal(await f.complete(), true);
  assert.equal(f.remote.objects.size, 0);
});

test("crash after reservation before body is recoverable; legacy PUT stays fenced", async () => {
  const f = await fixture("9803");
  const key = await f.assets.multipart.begin(f.id, { kind: "upload", object: randomUUID() });
  await f.repo.account(f.owner, {}, async (tx) => {
    const current = await tx.job(f.id);
    await tx.reserve(current, randomUUID(), [key], time, f.assets.multipart.scope);
    await tx.reserve(current, randomUUID(), [{ object: randomUUID(), kind: "upload" }], time);
  });

  // 旧 PUT の予約に uploadId はない。自動照合は対象バケットの multipart だけに限定する。
  await f.close();
  assert.equal(await f.restart(0, new Bucket().adapter()), 0);
  assert.equal(f.remote.uploads.size, 1);
  assert.equal(await f.restart(), 0);
  assert.equal(f.remote.uploads.size, 0);
  assert.equal((await f.pending()).length, 1);
  assert.equal(await f.complete(), false);
});

test("late completion cannot resurrect bytes after confirmed NoSuchUpload", async (t) => {
  const f = await fixture("9804");
  f.remote.mode = "late";
  await assert.rejects(f.send(), /pending completion/);
  await f.close();
  f.remote.probe = "active";
  assert.equal(await f.restart(), 1);
  assert.equal(await f.complete(), false);
  assert.equal((await f.pending())[0]!.fenced, 1);
  assert.ok(!f.remote.calls.includes("ListObjectsV2"));

  // 空の ListParts だけでは解放しない。明示的な終了確認後は同じ ID の完了が必ず拒否される。
  f.remote.probe = "gone";
  assert.equal(await f.restart(MINUTE), 0);
  assert.equal(await f.complete(), true);
  assert.throws(() => f.remote.commit(f.remote.deferred!), /NoSuchUpload/);
  assert.equal(f.remote.objects.size, 0);
  t.diagnostic(JSON.stringify({ delayedAfterAbort: f.remote.calls }));
});

test("late completion wins before abort and recovery retires exactly its object", async (t) => {
  const f = await fixture("9810");
  f.remote.mode = "late";
  await assert.rejects(f.send(), /pending completion/);

  // 異常終了後に R2 側だけが確定した状態を作る。新しいワーカーが全 ID と所有権を照合する。
  f.remote.commit(f.remote.deferred!);
  assert.equal(await f.restart(61_000), 0);
  assert.equal(f.remote.objects.size, 0);
  assert.deepEqual(await f.pending(), []);
  assert.deepEqual(f.remote.calls.slice(3), [
    "AbortMultipartUpload", "ListParts", "ListObjectsV2", "HeadObject",
    "ListObjectsV2", "HeadObject", "DeleteObjects",
  ]);
  t.diagnostic(JSON.stringify({ committedBeforeAbort: f.remote.calls }));
});

test("missing ETag, unknown 404 and authorization failures keep the deletion obligation", async () => {
  const f = await fixture("9805");
  f.remote.mode = "no-etag";
  await assert.rejects(f.send(), /ETag/);
  assert.ok(!f.remote.calls.includes("CompleteMultipartUpload"));
  await f.close();

  // 失敗ごとに予約を残す。正常な終了証拠が得られるまでオブジェクトは参照しない。
  for (const [i, mode] of ["denied", "ambiguous", "wrong-code"].entries()) {
    f.remote.probe = mode;
    assert.equal(await f.restart(i * MINUTE), 1);
    assert.equal((await f.pending())[0]!.discard_at, null);
    assert.equal(await f.complete(), false);
    assert.ok(!f.remote.calls.includes("ListObjectsV2"));
  }
  f.remote.probe = "gone";
  assert.equal(await f.restart(3 * MINUTE), 0);
  assert.equal(await f.complete(), true);
});

test("committed response loss protects the retry and checks write ID before every delete", async (t) => {
  const f = await fixture("9806");
  f.remote.mode = "committed";
  await assert.rejects(f.send(), /completion response lost/);
  const old = [...f.remote.objects.values()][0]!;
  const originalId = old.id;
  f.remote.mode = "ok";
  await f.send();
  const keep = (await f.input()).objectId;
  assert.equal(f.remote.objects.size, 2);

  // 異なる writeId は消さない。終了照合後の削除失敗でも次回は同じ識別子を再検査する。
  old.id = randomUUID();
  assert.equal(await f.restart(), 1);
  assert.equal((await f.pending())[0]!.discard_at, null);
  old.id = originalId;
  f.remote.onDelete = () => { throw new Error("lost deletion"); };
  assert.equal(await f.restart(MINUTE), 1);
  f.remote.onDelete = undefined;
  old.id = randomUUID();
  assert.equal(await f.restart(2 * MINUTE), 1);
  assert.equal(f.remote.objects.size, 2);

  // 証明された旧キーのみを消し、再送済み入力の物理キーを保護する。
  old.id = originalId;
  assert.equal(await f.restart(3 * MINUTE), 0);
  assert.deepEqual(await f.pending(), []);
  assert.equal(f.remote.objects.size, 1);
  assert.deepEqual(await f.assets.read(f.id, keep, "upload"), body);
  t.diagnostic(JSON.stringify({ retryAndMismatch: f.remote.calls }));
});

test("withdrawal during a part aborts its ID and prevents a later completion", async () => {
  const f = await fixture("9807");
  const verify = f.remote.onPart!;
  f.remote.onPart = async (id, entry) => {
    await verify(id, entry);
    await f.close();
    assert.equal(await f.restart(), 0);
    assert.equal(await f.complete(), true);
  };

  // 遅れたパートが復帰しても同じ ID に再送できず、別の ID を作り直すこともない。
  await assert.rejects(f.send(), /NoSuchUpload/);
  assert.equal(f.remote.objects.size, 0);
  assert.deepEqual(await f.pending(), []);
  assert.ok(!f.remote.calls.includes("CompleteMultipartUpload"));
});

test("cancel after a part and partial batch failure release only after every upload stops", async () => {
  const f = await fixture("9808");
  const abort = new AbortController();
  const verify = f.remote.onPart!;
  f.remote.onPart = async (id, entry) => {
    await verify(id, entry);
    abort.abort();
  };
  const writes = [1, 2].map(() => ({ object: randomUUID(), kind: "result" as const, bytes: body }));
  await assert.rejects(publishAssets(f.repo, f.assets, {
    owner: f.owner, id: f.id, now: () => time, writes, authorize: () => true, apply: unused, signal: abort.signal,
  }), { name: "AbortError" });
  assert.equal(f.remote.uploads.size, 2);
  assert.equal(f.remote.calls.filter((x) => x === "UploadPart").length, 1);
  assert.equal(await f.restart(), 0);
  assert.equal(f.remote.uploads.size, 0);

  // 一件目のみ確定し二件目が応答喪失した場合、両方が停止して初めて一件目を消す。
  let index = 0;
  f.remote.onPart = async (id, entry) => {
    await verify(id, entry);
    if (++index === 2) f.remote.mode = "part-loss";
  };
  await assert.rejects(publishAssets(f.repo, f.assets, {
    owner: f.owner, id: f.id, now: () => time, authorize: () => true, apply: unused,
    writes: writes.map((item) => ({ ...item, object: randomUUID() })),
  }), /part response lost/);
  assert.equal(f.remote.objects.size, 1);
  f.remote.probe = "active";
  assert.equal(await f.restart(), 1);
  assert.equal(f.remote.objects.size, 1);
  f.remote.probe = "gone";
  assert.equal(await f.restart(MINUTE), 0);
  assert.equal(f.remote.uploads.size + f.remote.objects.size, 0);
});

test("a claimed reservation rejects publication and an existing reference blocks recovery", async () => {
  const f = await fixture("9809");
  f.remote.mode = "committed";
  await assert.rejects(f.send(), /completion response lost/);
  const [claim] = await f.repo.claimMultipart(f.assets.multipart.scope, time);
  assert.ok(claim);
  await assert.rejects(f.repo.account(f.owner, {}, async (tx) => tx.consume(await tx.job(f.id), claim.id)),
    { code: "STATE_CONFLICT" });

  // 不整合な公開参照を模擬する。ストレージの終了確認に成功しても削除許可は発行しない。
  await f.repo.account(f.owner, {}, async (tx) => {
    const current = await tx.job(f.id);
    current.inputs[0]!.objectId = claim.keys[0]!.object;
    await tx.save(current);
  });
  assert.equal(await f.restart(MINUTE), 1);
  assert.equal((await f.pending())[0]!.discard_at, null);
  assert.equal(f.remote.objects.size, 1);
  assert.ok(!f.remote.calls.includes("DeleteObjects"));
});

test("real SDK parses NoSuchUpload distinctly from generic 404 on loopback", async () => {
  let typed = false;
  const calls: string[] = [];
  const server = createServer((req, res) => {
    const url = new URL(req.url!, "http://127.0.0.1");
    if (req.method === "DELETE") {
      calls.push("abort");
      res.writeHead(204).end();
    } else if (url.searchParams.has("uploadId")) {
      calls.push("parts");
      const code = typed ? "NoSuchUpload" : "NotFound";
      res.writeHead(404, { "Content-Type": "application/xml" }).end(
        `<Error><Code>${code}</Code><Message>fixture</Message></Error>`,
      );
    } else {
      calls.push("list");
      res.writeHead(200, { "Content-Type": "application/xml" }).end(
        "<ListBucketResult><IsTruncated>false</IsTruncated><KeyCount>0</KeyCount></ListBucketResult>",
      );
    }
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert.ok(address && typeof address === "object");
  const client = new S3Client({
    endpoint: `http://127.0.0.1:${address.port}`, region: "auto", forcePathStyle: true, maxAttempts: 1,
    credentials: { accessKeyId: "synthetic-test", secretAccessKey: "synthetic-no-real-key" },
  });

  // 実 SDK が XML から復元したエラー名と HTTP 404 が両方揃った場合のみ一覧へ進む。
  try {
    const r2 = new R2Assets(client, bucket, client, "fixture");
    const key: UploadKey = { object: randomUUID(), kind: "original", writeId: randomUUID(), uploadId: "fixture" };
    const id = randomUUID();
    await assert.rejects(r2.multipart.reconcile(id, [key]), { name: "NotFound" });
    typed = true;
    await r2.multipart.reconcile(id, [key]);
    assert.deepEqual(calls, ["abort", "parts", "abort", "parts", "list"]);
  } finally {
    client.destroy();
    server.close();
    await once(server, "close");
  }
});

// 実際に複数の要求が重なる時点を固定し、応答の順序をテスト側から決める。
function gate() {
  let open!: () => void;
  const wait = new Promise<void>((resolve) => { open = resolve; });
  return { wait, open };
}

// 原本以外の処理と切り離し、準備と同じ物理キーの束を発行する。
function batch(f: Awaited<ReturnType<typeof fixture>>, sizes: number[], signal?: AbortSignal) {
  const writes = sizes.map((size, i) => ({
    object: randomUUID(), kind: "original" as const, bytes: Buffer.alloc(size, i),
  }));
  const run = () => publishAssets(f.repo, f.assets, {
    owner: f.owner, id: f.id, now: () => time, signal, writes, authorize: () => true,
    apply: (job) => {
      job.pages = writes.map((item, order) => ({
        id: randomUUID(), objectId: item.object, order, fileName: order + ".png",
        state: "PENDING", attempt: 0, nextRun: 0,
      }));
    },
  });
  return { writes, run };
}

test("create failure drains siblings and aborts only returned IDs without reserving", async () => {
  const f = await fixture("9820");
  const hold = gate();
  const full = gate();
  let starts = 0;
  f.remote.beforeCreateReply = async () => {
    if (++starts === 4) full.open();
    if (starts === 2) throw new Error("lost create");
    await hold.wait;
  };

  // 失敗の通知後も三件が応答するまで清掃を始めず、次の組は作成しない。
  const done = assert.rejects(batch(f, Array(9).fill(1)).run(), /lost create/);
  await full.wait;
  assert.deepEqual(await f.pending(), []);
  assert.equal(f.remote.calls.length, 4);
  hold.open();
  await done;
  assert.equal(starts, 4);
  assert.equal(f.remote.calls.filter((name) => name === "AbortMultipartUpload").length, 3);
  assert.equal(f.remote.uploads.size, 1);
  assert.equal([...f.remote.uploads.values()][0]!.data, undefined);
  assert.deepEqual(await f.pending(), []);
});

test("cancel during creation stops subsequent groups and retires every known ID", async () => {
  const f = await fixture("9821");
  const stop = new AbortController();
  const hold = gate();
  const full = gate();
  let starts = 0;
  f.remote.beforeCreateReply = async () => {
    if (++starts === 4) full.open();
    await hold.wait;
  };

  const done = batch(f, Array(10).fill(1), stop.signal).run();
  await full.wait;
  stop.abort();
  hold.open();
  await done;

  // 作成応答をすべて回収し、予約とパート送信を開始しない。
  assert.equal(starts, 4);
  assert.equal(f.remote.uploads.size, 0);
  assert.deepEqual(await f.pending(), []);
  assert.equal(f.remote.calls.includes("UploadPart"), false);
});

for (const [i, reason] of ["failure", "cancel", "withdraw"].entries()) {
  test("in-flight parts drain before cleanup on " + reason, async () => {
    const f = await fixture(String(9822 + i));
    const stop = new AbortController();
    const hold = gate();
    const full = gate();
    const verify = f.remote.onPart!;
    let starts = 0;
    let verified = 0;
    f.remote.onPart = async (id, entry) => {
      const index = ++starts;
      await verify(id, entry);
      if (++verified === 4) full.open();
      if (index === 1 && reason === "failure") throw new Error("injected failure");
      await hold.wait;
    };

    // 既存の清掃ワーカーをもう一つ動かしても、保留中の要求に先行して削除してはならない。
    const done = assert.rejects(batch(f, Array(9).fill(1), stop.signal).run(),
      reason === "failure" ? /injected failure/ : { name: "AbortError" });
    await full.wait;
    if (reason === "withdraw") await f.close();
    if (reason !== "failure") stop.abort();
    assert.equal(await f.restart(), 0);
    assert.equal(f.remote.calls.includes("AbortMultipartUpload"), false);
    assert.equal((await f.pending())[0]!.discard_at, null);
    if (reason === "withdraw") assert.equal(await f.complete(), false);

    // 同じ組の残りの転送が戻ってから停止と照合に進む。後続パートと新しい確定は発行しない。
    hold.open();
    await done;
    assert.equal(starts, 4);
    assert.equal(f.remote.calls.includes("CompleteMultipartUpload"), false);
    assert.equal(await f.restart(), 0);
    assert.equal(f.remote.uploads.size + f.remote.objects.size, 0);
    assert.deepEqual(await f.pending(), []);
    if (reason === "withdraw") assert.equal(await f.complete(), true);
  });
}

test("large inputs share a 15 MiB in-flight cap and never copy or permute payloads", async (t) => {
  const f = await fixture("9826");
  const mib = 1024 * 1024;
  const sizes = [8, 7, 8, 8, 1, 1, 1, 1].map((size) => size * mib);
  const { run, writes } = batch(f, sizes);
  const base = f.remote.send.bind(f.remote);
  let bytes = 0;
  let peak = 0;
  let active = 0;
  let max = 0;
  f.remote.send = async (command: Command) => {
    if (!command.input.Body) return base(command);
    const data = command.input.Body;
    bytes += data.length;
    peak = Math.max(peak, bytes);
    max = Math.max(max, ++active);
    try {
      await new Promise<void>((resolve) => setImmediate(resolve));
      return await base(command);
    } finally {
      active--;
      bytes -= data.length;
    }
  };

  // 転送中バイト数と同時数を独立に確認し、呼び出し元のバッファ参照と ID を照合する。
  await run();
  assert.equal(peak, 15 * mib);
  assert.equal(max, 4);
  assert.equal(bytes, 0);
  for (const item of writes) {
    assert.equal(f.remote.objects.get(`webtoon/v1/${f.id}/${item.object}.original`)?.data, item.bytes);
  }
  t.diagnostic(JSON.stringify({ peakBodyBytes: peak, peakUploads: max, fixturePeakRssKiB: process.resourceUsage().maxRSS }));
});

// 同時に待っている同一遅延の応答だけをまとめて進める。毎回逆順に返し、添字の取り違えも調べる。
async function prepareBoundary(owner: string, count: number, delay: number, archive: boolean, single: boolean) {
  const repo = new Repository(pool);
  const remote = new Bucket();
  const r2 = remote.adapter();
  let clock = time;
  let measuring = false;
  let peak = 0;
  let rounds = 0;
  let puts = 0;
  const waiting: Array<() => void> = [];
  const waitForStorage = () => new Promise<void>((resolve) => {
    waiting.push(resolve);
    peak = Math.max(peak, waiting.length);
    if (waiting.length !== 1) return;
    setImmediate(() => {
      clock += delay;
      rounds++;
      for (const wake of waiting.splice(0).reverse()) wake();
    });
  });
  const send = remote.send.bind(remote);
  remote.send = async (command: Command) => {
    if (measuring) {
      const name = command.constructor.name;
      if (name === "GetObjectCommand") clock += 100;
      if (["CreateMultipartUploadCommand", "UploadPartCommand", "CompleteMultipartUploadCommand"].includes(name)) {
        await waitForStorage();
      }
    }
    return send(command);
  };
  const assets: AssetStorage = single ? {
    read: r2.read.bind(r2), discard: unused, removeJob: unused,
    async write(id, object, kind, data) {
      if (measuring) {
        clock += delay;
        puts++;
      }
      const key = `webtoon/v1/${id}/${object}.${kind}`;
      remote.objects.set(key, { id: "", key, data });
    },
  } : r2;

  // ページごとに異なる PNG を逆順で渡す。入力の保存には実サービスのアップロード処理を使用する。
  const jobs = new Jobs(repo, assets, { issue: () => "fixture", verify: () => {} }, links, () => clock);
  const originals = new Map<string, Buffer>();
  for (let i = count; i > 0; i--) originals.set("page" + i + ".png", await png(i + 4));
  const payloads = archive ? new Map([["pages.zip", zip([...originals])]]) : originals;
  const files = [...payloads].map(([fileName, bytes]) => ({
    clientFileId: fileName, fileName, sizeBytes: bytes.length, contentType: archive ? "application/zip" : "image/png",
  }));
  const source = archive ? { kind: "ZIP", archive: files[0] } : { kind: "FILES", files };
  const { jobId } = await jobs.create(owner, randomUUID(), { sourceLanguage: "ja", targetLanguage: "ko", source });
  const state = () => repo.account(owner, {}, (tx) => tx.job(jobId));
  for (const input of (await state()).inputs) {
    await jobs.upload(jobId, input.objectId, {}, input.contentType, Readable.from([payloads.get(input.fileName)!]));
  }
  await jobs.change(owner, jobId, "prepare", randomUUID(), {});

  // 準備の取得から公開までを測る。実 CPU・SQL 時間は仮想時刻に加算せず、別に実時間も記録する。
  const worker = new Worker(repo, assets, links, { translate: unused }, () => clock);
  const started = performance.now();
  measuring = true;
  await worker.tick(new AbortController().signal);
  measuring = false;
  const wallMs = Math.round(performance.now() - started);
  const current = await state();
  assert.equal(waiting.length, 0);
  assert.equal(remote.uploads.size, 0);
  assert.equal(current.status, "READY");
  assert.equal(current.pages.length, count);
  assert.equal(current.prepareAttempts, 1);
  assert.equal(new Set(current.pages.map((item) => item.objectId)).size, count);

  // 完了の逆順にかかわらず自然順、物理キー、保存した内容とハッシュの四つが一致する。
  for (const [index, page] of current.pages.entries()) {
    const name = "page" + (index + 1) + ".png";
    assert.equal(page.order, index);
    assert.equal(page.fileName, name);
    const path = `webtoon/v1/${jobId}/${page.objectId}.original`;
    const data = remote.objects.get(path)!.data!;
    assert.deepEqual(data, originals.get(name));
    assert.equal(page.sha256, hash(data));
  }
  assert.equal(rounds, single ? 0 : 3 * Math.ceil(count / 4));
  assert.equal(peak, single ? 0 : 4);
  assert.equal(puts, single ? count : 0);
  return { count, delay, archive, single, elapsed: clock - time, peak, rounds, puts, wallMs, status: current.status };
}

const boundaries = [
  [100, 400, false, true], [100, 366, false, false], [100, 367, false, false],
  [92, 400, false, false], [93, 400, false, false], [100, 400, false, false],
  [100, 399, true, false], [100, 400, true, false], [100, 400, true, true],
  [100, 1099, false, true], [100, 1099, false, false], [100, 1198, true, true], [100, 1198, true, false],
] as const;
for (const [i, [count, delay, archive, single]] of boundaries.entries()) {
  test("bounded preparation with virtual storage " + i, async (t) => {
    const result = await prepareBoundary(String(9900 + i), count, delay, archive, single);
    t.diagnostic(JSON.stringify(result));

    // 同じ遅延での単一 PUT 構成の所要時間内に一覧を確定する。
    assert.ok(result.elapsed <= (archive ? 100 : 100 * count) + delay * count);
    assert.ok(result.elapsed < 2 * MINUTE);
  });
}

test("another process changing revision prevents a new group even without an interrupt", async () => {
  const f = await fixture("9827");
  const check = f.remote.onPart!;
  let count = 0;
  f.remote.onPart = async (id, entry) => {
    await check(id, entry);
    if (++count !== 1) return;

    // 別接続で取消が先に確定する。すでに送った四件は未公開のまま回収する。
    await new Repository(pool).account(f.owner, {}, async (tx) => {
      const job = await tx.job(f.id);
      job.status = "CANCELLED";
      job.revision += 1;
      await tx.save(job);
    });
  };

  await batch(f, Array(9).fill(1)).run();
  assert.equal(count, 4);
  assert.equal((await f.pending()).length, 1);
  assert.equal(await f.restart(), 0);
  assert.equal(f.remote.objects.size + f.remote.uploads.size, 0);
  assert.deepEqual(await f.pending(), []);
});
