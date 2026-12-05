import { createHash, createHmac, randomUUID, timingSafeEqual } from "node:crypto";
import { mkdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { isAbsolute, join, resolve } from "node:path";
import { HttpFailure, JOBS, UUID, type EngineResult } from "./contracts.js";

export type AssetKind = "upload" | "original" | "result";

/** 非公開ストレージの契約。ジョブ・オブジェクト ID はサービス採番の UUID を使用する。 */
export interface AssetStorage {
  /** 確定した名前でバイト全体を保存する。失敗時に呼び出し元は DB 参照を発行しない。 */
  write(job: string, object: string, kind: AssetKind, bytes: Buffer): Promise<void>;
  /** 指定された種類を読み取り、見つからない場合や接続失敗時は例外を返す。 */
  read(job: string, object: string, kind: AssetKind): Promise<Buffer>;
  /** 厳密なジョブ名前空間を消去する。既に空なら成功とし、部分失敗は例外を返す。 */
  removeJob(job: string): Promise<void>;
}

/** 既存のページ・アップロード形式で、有効期限とオブジェクトに限定したチケットを発行する。 */
export class Tickets {
  constructor(private readonly origin: URL, private readonly key: Buffer) {}

  /** HTTP メソッド、ジョブ、オブジェクト、有効期限を固定し、設定済みの公開 origin を使う。 */
  issue(method: "GET" | "PUT", job: string, object: string, expires: number): string {
    const action = method === "GET" ? "original" : "upload";
    const url = new URL(`${JOBS}/${job}/files/${object}/${action}`, this.origin);
    url.searchParams.set("expires", String(expires));
    url.searchParams.set("ticket", this.sign(method, job, object, expires));
    return url.toString();
  }

  /** URL 内の認証情報を検査し、期限切れや改変された要求を一律 404 にする。 */
  verify(method: "GET" | "PUT", job: string, object: string, query: Record<string, unknown>, now: number): void {
    const expires = typeof query.expires === "string" ? Number(query.expires) : NaN;
    const ticket = query.ticket;
    if (!Number.isSafeInteger(expires) || expires <= now || String(expires) !== query.expires ||
        typeof ticket !== "string" || !/^[A-Za-z0-9_-]{43}$/.test(ticket) ||
        !timingSafeEqual(Buffer.from(ticket), Buffer.from(this.sign(method, job, object, expires)))) {
      throw new HttpFailure(404, "NOT_FOUND");
    }
  }

  // HTTP メソッドを含む固定フォーマットを HMAC で署名する。
  private sign(method: string, job: string, object: string, expires: number): string {
    return createHmac("sha256", this.key).update(`${method}/${job}/${object}/${expires}`).digest("base64url");
  }
}

/** 非公開ディレクトリにジョブ単位で保存し、書き込み途中のデータを公開しない。 */
export class PrivateAssets implements AssetStorage {
  private readonly root: string;

  constructor(directory: string) {
    if (!isAbsolute(directory) || resolve(directory) === resolve(directory, "..")) {
      throw new Error("WEBTOON_ASSET_DIR must be an absolute private directory below the filesystem root");
    }
    this.root = resolve(directory);
  }

  /** ジョブ行をロックしてから呼び出し、同じボリュームで完全なデータのみ原子的に反映する。 */
  async write(job: string, object: string, kind: AssetKind, bytes: Buffer): Promise<void> {
    const folder = this.folder(job);
    const destination = this.file(job, object, kind);
    const pending = join(folder, randomUUID() + ".pending");
    await mkdir(folder, { recursive: true, mode: 0o700 });
    try {
      await writeFile(pending, bytes, { flag: "wx", mode: 0o600, flush: true });
      await rename(pending, destination);
    } finally {
      await rm(pending, { force: true });
    }
  }

  /** 明示されたジョブ、オブジェクト、用途で非公開バイトを読み取る。 */
  read(job: string, object: string, kind: AssetKind): Promise<Buffer> {
    return readFile(this.file(job, object, kind));
  }

  /** 期限または退会でアクセスを閉じたジョブのディレクトリを丸ごと削除する。 */
  removeJob(job: string): Promise<void> {
    return rm(this.folder(job), { recursive: true, force: true });
  }

  // UUID 検証により、再帰削除も設定済みルート直下に限定する。
  private folder(job: string): string {
    if (!UUID.test(job)) throw new Error("Invalid internal job ID");
    return join(this.root, job);
  }

  // パスにクライアントのファイル名を使用しない。
  private file(job: string, object: string, kind: AssetKind): string {
    if (!UUID.test(object)) throw new Error("Invalid internal object ID");
    return join(this.folder(job), `${object}.${kind}`);
  }
}

/** 原本の同一性検査と正規化要求の冪等判定に SHA-256 を使用する。 */
export function hash(data: Buffer | string): string {
  return createHash("sha256").update(data).digest("hex");
}

/** 検証時に保存された OCR v1 結果を、原本とは別のオブジェクトから取得する。 */
export async function readResult(assets: AssetStorage, job: string, object: string): Promise<EngineResult> {
  return JSON.parse((await assets.read(job, object, "result")).toString("utf8")) as EngineResult;
}
