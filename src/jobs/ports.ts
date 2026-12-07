import type { Attribution, EngineResult, ImageInfo, InputIssue, Page } from "./model.js";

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

/** 原本・アップロードを既存形式の期限付きチケットで公開するポート。 */
export interface AssetTickets {
  issue(method: "GET" | "PUT", job: string, object: string, expires: number): string;
  verify(method: "GET" | "PUT", job: string, object: string, query: Record<string, unknown>, now: number): void;
}

/** OCR、翻訳と座標検証をページ一枚に限定するワーカー側の契約。 */
export interface PageOcr {
  /** 一つの試行を実行する。応答とエラーは内部サービスから公開契約の型へ変換する。 */
  translate(bytes: Buffer, image: ImageInfo, sourceLanguage: string, targetLanguage: string,
    signal: AbortSignal): Promise<EngineResult>;
}

type Candidate = { page: Page; bytes?: Buffer };
export type Prepared = { candidates: Candidate[]; issues: InputIssue[]; attribution?: Attribution };

/** 許可済みエピソードを選び、ページ原本は指定を受けてから取得するポート。 */
export interface EpisodeSource {
  canonical(url: unknown): string;
  prepare(url: string | undefined, signal: AbortSignal): Promise<Prepared>;
  acquire(path: string, signal: AbortSignal): Promise<Buffer>;
}
