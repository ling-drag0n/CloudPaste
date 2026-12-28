import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import crypto from "node:crypto";

import { sendDocumentStream } from "../src/storage/drivers/telegram/TelegramOperations.js";

test("sendDocumentStream 流式发送 multipart，内容与长度完整", async () => {
  const size = 512 * 1024 + 123;
  const payload = crypto.randomBytes(size);
  const wantSha = crypto.createHash("sha256").update(payload).digest("hex");

  let received = null;
  const server = http.createServer((req, res) => {
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => {
      const raw = Buffer.concat(chunks);
      const boundary = /boundary=(.+)$/.exec(req.headers["content-type"] || "")?.[1];
      let ok = false;
      if (boundary) {
        const body = raw.toString("latin1");
        const parts = body.split(`--${boundary}`).slice(1, -1);
        let chatId = null;
        let document = null;
        let filename = null;
        for (const p of parts) {
          const sep = p.indexOf("\r\n\r\n");
          const hdr = p.slice(0, sep);
          let value = p.slice(sep + 4);
          if (value.endsWith("\r\n")) value = value.slice(0, -2);
          if (hdr.includes('name="chat_id"')) chatId = value;
          if (hdr.includes('name="document"')) {
            document = Buffer.from(value, "latin1");
            filename = /filename="([^"]*)"/.exec(hdr)?.[1] ?? null;
          }
        }
        const sha = document ? crypto.createHash("sha256").update(document).digest("hex") : null;
        ok =
          chatId === "-1001234" &&
          filename === "chunk.bin.part3" &&
          sha === wantSha &&
          Number(req.headers["content-length"]) === raw.length;
        received = { size: document?.length, shaOk: sha === wantSha, lengthOk: Number(req.headers["content-length"]) === raw.length };
      }
      res.writeHead(200, { "content-type": "application/json" });
      res.end(
        JSON.stringify(
          ok
            ? { ok: true, result: { message_id: 42, document: { file_id: "file123", file_unique_id: "uniq" } } }
            : { ok: false, error_code: 400, description: `bad multipart ${JSON.stringify(received)}` }
        )
      );
    });
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const port = server.address().port;

  const driver = {
    apiBaseUrl: `http://127.0.0.1:${port}`,
    botToken: "TESTTOKEN",
    targetChatId: "-1001234",
    uploadConcurrency: 1,
    verifyAfterUpload: false,
    async _sleep() {},
  };

  let offset = 0;
  const stream = new ReadableStream({
    pull(controller) {
      if (offset >= payload.length) return controller.close();
      const end = Math.min(offset + 64 * 1024, payload.length);
      controller.enqueue(new Uint8Array(payload.subarray(offset, end)));
      offset = end;
    },
  });

  try {
    const result = await sendDocumentStream(driver, stream, payload.length, { filename: "chunk.bin.part3" });
    assert.equal(result.messageId, 42);
    assert.equal(result.fileId, "file123");
    assert.equal(result.fileUniqueId, "uniq");
    assert.equal(received?.size, size);
    assert.equal(received?.shaOk, true);
    assert.equal(received?.lengthOk, true);
  } finally {
    server.close();
  }
});
