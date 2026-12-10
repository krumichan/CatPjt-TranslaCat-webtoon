import { load } from "cheerio";
import { JobFailure, MAX_IMAGE, MAX_PAGES, MIB, WorkFailure, type Attribution } from "../../jobs/model.js";
import type { EpisodeSource, Prepared } from "../../jobs/ports.js";
import { newPage } from "../../jobs/page.js";
import { limitedBody } from "./limited-body.js";

const MIMI_HOST = "mimiandeunice.com";
export const MIMI_EPISODE = "https://mimiandeunice.com/2011/06/07/censorship-vs-copyright/";
const CREDIT: Attribution = {
  title: "Censorship Vs. Copyright",
  creator: "Nina Paley",
  sourceURL: MIMI_EPISODE,
  licenseName: "CC BY-SA 3.0",
  licenseURL: "https://creativecommons.org/licenses/by-sa/3.0/",
  changes: "Translation overlay by TranslaCat under CC BY-SA 3.0. Original artwork is unchanged.",
};

const MAX_LINK_HTML = 2 * MIB;

/** 許可された回だけを取得し、ユーザーから渡された任意の URL への接続を防ぐ。 */
export class EpisodeLinks implements EpisodeSource {
  constructor(private readonly approved: ReadonlySet<string>, private readonly request = fetch) {}

  /** 正規 URL を設定で有効にしている場合に限って登録する。 */
  canonical(url: unknown): string {
    if (url !== MIMI_EPISODE || !this.approved.has(url)) throw new JobFailure("unsupported", "UNSUPPORTED_LINK");
    return url;
  }

  /** DOM の掲載順を保持する。ページ原本の取得は選択後まで遅延する。 */
  async prepare(url: string | undefined, signal: AbortSignal): Promise<Prepared> {
    if (url !== MIMI_EPISODE || !this.approved.has(url)) {
      throw new WorkFailure("LINK_PREPARATION_INVALID", "ACQUIRE");
    }

    // 公開元の HTML を取得し、関連画像を除きつつ原本リンクを優先する。Set は DOM での初出順を保持する。
    const html = await this.read(url, "text/html", MAX_LINK_HTML, "LINK_PREPARATION_INVALID", signal);
    const document = load(html.toString("utf8"));
    const images = new Set<string>();
    for (const node of document(
      "#comic img, #comic-wrap img, .comicpane img, .post-bodycopy a[href*=ME_402_CensorshipVsCopyright1] img",
    ).toArray()) {
      const image = document(node);
      const source = creatorImage(image.closest("a[href]").attr("href")) ?? creatorImage(image.attr("src"));
      if (source) images.add(source);
    }
    if (images.size === 0 || images.size > MAX_PAGES) throw new WorkFailure("LINK_PREPARATION_INVALID", "ACQUIRE");

    // ページ数が確定してから ID を採番する。この時点では選択されていない画像のバイトを取得しない。
    const candidates = [...images].map((sourcePath, order) => ({
      page: { ...newPage(sourcePath.slice(sourcePath.lastIndexOf("/") + 1), order), sourcePath },
    }));
    return { candidates, issues: [], attribution: CREDIT };
  }

  /**
   * 保存済み候補のパスから、許可した公開元の画像を一枚だけサイズ制限付きで取得する。
   * 現在の許可設定に合わないパスは取得前に拒否し、取得中は呼び出し元の中断を伝える。
   */
  async acquire(path: string, signal: AbortSignal): Promise<Buffer> {
    // 保存時の検査だけに頼らず、取得直前の公開範囲にパスが残っているか確認する。
    const url = creatorImage(path);
    if (!url || !this.approved.has(MIMI_EPISODE)) throw new WorkFailure("LINK_ASSET_UNAVAILABLE", "ACQUIRE");
    return this.read(url, "image/", MAX_IMAGE, "LINK_ASSET_UNAVAILABLE", signal);
  }

  // リダイレクトやアプリの認証情報を送信せず、レスポンス全体に時間とサイズの上限を適用する。
  private async read(url: string, type: string, limit: number, code: string, signal: AbortSignal): Promise<Buffer> {
    try {
      const response = await this.request(url, {
        redirect: "error",
        headers: { accept: type === "image/" ? "image/png,image/jpeg,image/webp" : type },
        signal: AbortSignal.any([signal, AbortSignal.timeout(8_000)]),
      });
      // 応答種別と申告サイズを先に確認し、不適合ならストリームを破棄する。実際のサイズは読み取り中にも測る。
      if (response.status !== 200 || !response.headers.get("content-type")?.toLowerCase().startsWith(type) ||
          Number(response.headers.get("content-length")) > limit) {
        await response.body?.cancel();
        throw new WorkFailure(code, "ACQUIRE", response.status === 429 || response.status >= 500);
      }
      return await limitedBody(response, limit, new WorkFailure(code, "ACQUIRE"));
    } catch (error) {
      if (error instanceof WorkFailure) throw error;
      throw new WorkFailure(code, "ACQUIRE", true);
    }
  }
}

// URL を公開元の限定されたアップロードパスに絞り、旧 HTTP リンクは HTTPS として解決する。
function creatorImage(value: string | undefined): string | undefined {
  if (!value || value.length > 2048 || /[\\\s?#]/.test(value) ||
      /(?:^|\/)\.{1,2}(?:\/|$)/.test(value) || /:\d+(?:\/|$)/.test(value)) return;

  try {
    // 相対 URL の解決後に公開元を再確認し、資格情報・任意のポート・許可外パスを引き継がない。
    const url = new URL(value, MIMI_EPISODE);
    if (url.hostname === MIMI_HOST && ["http:", "https:"].includes(url.protocol) &&
        !url.port && !url.username && !url.password &&
        /^\/wp-content\/uploads\/\d{4}\/\d{2}\/[A-Za-z0-9_.-]+\.(png|jpe?g|webp)$/i.test(url.pathname)) {
      return `https://${MIMI_HOST}${url.pathname}`;
    }
  } catch {
    return;
  }
}
