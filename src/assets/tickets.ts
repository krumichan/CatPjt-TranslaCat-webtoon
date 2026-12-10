import { createHmac, timingSafeEqual } from "node:crypto";
import { JobFailure, JOBS } from "../jobs/model.js";
import type { AssetTickets } from "../jobs/ports.js";

/** 既存のページ・アップロード形式で、有効期限とオブジェクトに限定したチケットを発行する。 */
export class Tickets implements AssetTickets {
  constructor(private readonly origin: URL, private readonly key: Buffer) {}

  /** HTTP メソッド、ジョブ、オブジェクト、有効期限を固定し、設定済みの公開 origin を使う。 */
  issue(method: "GET" | "PUT", job: string, object: string, expires: number): string {
    // メソッドに対応する公開パスを選んでから署名する。呼び出し側で URL を組み立て直すと検証に失敗する。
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
    // 正規形の期限と固定長の署名だけを比較へ進める。比較関数には同じ長さのバイト列が必要。
    if (!Number.isSafeInteger(expires) || expires <= now || String(expires) !== query.expires ||
        typeof ticket !== "string" || !/^[A-Za-z0-9_-]{43}$/.test(ticket) ||
        !timingSafeEqual(Buffer.from(ticket), Buffer.from(this.sign(method, job, object, expires)))) {
      throw new JobFailure("missing", "NOT_FOUND");
    }
  }

  // HTTP メソッドを含む固定フォーマットを HMAC で署名する。
  private sign(method: string, job: string, object: string, expires: number): string {
    return createHmac("sha256", this.key).update(`${method}/${job}/${object}/${expires}`).digest("base64url");
  }
}
