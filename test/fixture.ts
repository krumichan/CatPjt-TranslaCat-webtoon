import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { crc32 } from "node:zlib";
import sharp from "sharp";

/** ページを識別できる内容を持つ小規模な正規 PNG を生成する。 */
export function png(width: number): Promise<Buffer> {
  return sharp({ create: { width, height: 4, channels: 3, background: "#465577" } }).png().toBuffer();
}

/** 中央ディレクトリを備えた STORE ZIP を、渡された順序で生成する。 */
export function zip(files: readonly (readonly [string, Buffer])[]): Buffer {
  const local: Buffer[] = [];
  const central: Buffer[] = [];
  let offset = 0;
  for (const [path, bytes] of files) {
    const name = Buffer.from(path);
    const crc = crc32(bytes);
    const header = Buffer.alloc(30);
    header.writeUInt32LE(0x04034b50);
    header.writeUInt16LE(20, 4);
    header.writeUInt16LE(0x0800, 6);
    header.writeUInt32LE(crc, 14);
    header.writeUInt32LE(bytes.length, 18);
    header.writeUInt32LE(bytes.length, 22);
    header.writeUInt16LE(name.length, 26);

    const directory = Buffer.alloc(46);
    directory.writeUInt32LE(0x02014b50);
    directory.writeUInt16LE(20, 4);
    header.copy(directory, 6, 4);
    directory.writeUInt32LE(offset, 42);
    central.push(directory, name);
    local.push(header, name, bytes);
    offset += header.length + name.length + bytes.length;
  }
  const eocd = Buffer.alloc(22);
  eocd.writeUInt32LE(0x06054b50);
  eocd.writeUInt16LE(files.length, 8);
  eocd.writeUInt16LE(files.length, 10);
  eocd.writeUInt32LE(central.reduce((sum, part) => sum + part.length, 0), 12);
  eocd.writeUInt32LE(offset, 16);
  return Buffer.concat([...local, ...central, eocd]);
}

/** 実際の HTTP multipart を確認し、合成画像の幅から成功または一時失敗を返す。 */
export async function mockOcr() {
  const seen: number[] = [];
  const temporarilyFail = new Set<number>();
  let hold: Promise<void> | undefined;
  let reportRequest: (() => void) | undefined;
  let active = 0;
  let peak = 0;
  const server = createServer((request, reply) => {
    void (async () => {
      active += 1;
      peak = Math.max(peak, active);
      try {
        if (request.method !== "POST" || request.url !== "/internal/v1/image-translation/page" ||
            request.headers["x-api-key"] !== "mock-ocr-only") return reply.writeHead(401).end();

        const chunks: Buffer[] = [];
        for await (const bytes of request) chunks.push(bytes);
        const contentType = request.headers["content-type"] ?? "";
        const form = await new Response(new Uint8Array(Buffer.concat(chunks)), {
          headers: { "content-type": contentType },
        }).formData();
        const file = form.get("file");
        if (!(file instanceof File) || file.type !== "image/png" || form.get("sourceLanguage") !== "ja" ||
            form.get("targetLanguage") !== "ko") return reply.writeHead(400).end();
        const meta = await sharp(Buffer.from(await file.arrayBuffer())).metadata();
        seen.push(meta.width);
        reportRequest?.();
        await hold;
        if (temporarilyFail.has(meta.width)) return reply.writeHead(503).end();

        return reply.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({
          state: "READY", ocrContractVersion: 1, widthPx: meta.width, heightPx: meta.height,
          segments: [{
            segmentId: "synthetic-1", readingOrder: 0, sourceText: "テスト", translatedText: "시험",
            polygon: [[0, 0], [2, 0], [2, 2], [0, 2]], confidence: 1,
            writingMode: "horizontal-ltr", needsReview: false,
          }],
        }));
      } finally {
        active -= 1;
      }
    })().catch(() => reply.writeHead(500).end());
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return {
    seen, temporarilyFail,
    url: new URL(`http://127.0.0.1:${(server.address() as AddressInfo).port}`),
    peak: () => peak,
    /**
     * 次の OCR 応答を保留し、受信を待つ entered と解除する resume を返す。
     * テストは受信後に取消を実行でき、OCR の完了が先行する競合を避けられる。
     */
    pause() {
      let release!: () => void;

      // 通知と保留を両方設定してから、テストが使う開始通知と解除操作を公開する。
      const entered = new Promise<void>((resolve) => { reportRequest = resolve; });
      hold = new Promise<void>((resolve) => { release = resolve; });
      return {
        entered,
        resume: () => {
          hold = undefined;
          reportRequest = undefined;
          release();
        }
      };
    },
    /** テスト専用のループバックサーバーを終了する。 */
    async close() {
      await new Promise<void>((resolve, reject) => {
        server.close((error) => error ? reject(error) : resolve());
        server.closeAllConnections();
      });
    },
  };
}
