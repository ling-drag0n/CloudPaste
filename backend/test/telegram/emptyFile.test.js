/**
 * TelegramStorageDriver 空文件（0 字节）行为测试
 *
 * 背景：Telegram Bot API 的 sendDocument 拒绝空附件（400 Bad Request: file must be non-empty），
 * 而 WebDAV 客户端（例如 rclone VFS / NAS 挂载）在写入真实内容前，通常会先 PUT 一个 0 字节占位文件。
 *
 * - 数据层使用项目自带的 SQLiteAdapter（内存库）+ 正式迁移，走真实的 VfsNodesRepository SQL
 * - Telegram Bot API 通过 mock 全局 fetch 模拟：空附件返回与线上一致的 400，全程不发起网络请求
 */
import { test, mock } from "node:test";
import assert from "node:assert/strict";
import { createSQLiteAdapter } from "../../src/adapters/SQLiteAdapter.js";
import { ensureDatabaseReady } from "../../src/db/index.js";
import { UserType } from "../../src/constants/index.js";
import { VfsNodesRepository } from "../../src/repositories/VfsNodesRepository.js";
import { createUploadSessionRecord } from "../../src/utils/uploadSessions.js";
import TelegramStorageDriver from "../../src/storage/drivers/telegram/TelegramStorageDriver.js";
import { buildBotFileUrl, copyItem, renameItem } from "../../src/storage/drivers/telegram/TelegramOperations.js";

// 假 token / 假 chat id：仅用于拼接 URL 和索引归属，fetch 已被 mock，不会发起任何网络请求
const FAKE_BOT_TOKEN = "123456789:FAKE-BOT-TOKEN-FOR-TESTS-ONLY";
const FAKE_CHAT_ID = "-1001234567890";
const ADMIN_ID = "admin-test";
const CONFIG_ID = "cfg-telegram-test";
const MOUNT_ID = "mount-telegram";
const MOUNT_PATH = "/telegram";

// 与驱动内部约定一致：Telegram 的目录树归属 storage_config（scope），owner 为 config.admin_id
const OWNER = { ownerType: UserType.ADMIN, ownerId: ADMIN_ID };
const SCOPE = { scopeType: "storage_config", scopeId: CONFIG_ID };

// 跨测试递增，保证每个测试拿到不同的 file_id（TelegramFileInfoCache 是进程级缓存，按 file_id 命中）
let fileSeq = 0;

/**
 * 模拟 Telegram Bot API（只实现驱动用到的 sendDocument / getFile / 文件下载）
 */
function createFakeTelegramBotApi() {
  /** @type {Array<{method: string, size?: number}>} */
  const calls = [];
  /** @type {Map<string, {bytes: Uint8Array, path: string}>} */
  const files = new Map();
  let nextMessageId = 5000;

  const jsonResponse = (status, body) =>
    new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });

  const botApiPrefix = `/bot${FAKE_BOT_TOKEN}/`;
  const filePrefix = `/file${botApiPrefix}`;

  const fetchImpl = async (input, init = {}) => {
    const url = new URL(typeof input === "string" ? input : input instanceof URL ? input.href : input.url);
    const method = String(init.method || "GET").toUpperCase();
    const apiPath = url.pathname.startsWith(botApiPrefix) ? url.pathname.slice(botApiPrefix.length) : null;
    // 与真实文件服务一致：按解码后的路径查找文件
    const filePath = url.pathname.startsWith(filePrefix) ? decodeURIComponent(url.pathname.slice(filePrefix.length)) : null;

    if (apiPath === "sendDocument") {
      const document = init.body?.get?.("document");
      const size = document ? Number(document.size) : 0;
      calls.push({ method: "sendDocument", size });

      // 与线上一致：Telegram 拒绝空附件
      if (size === 0) {
        return jsonResponse(400, { ok: false, error_code: 400, description: "Bad Request: file must be non-empty" });
      }

      fileSeq += 1;
      const fileId = `file-${fileSeq}`;
      // 与线上一致：file_path 形如 documents/file_<id>.<扩展名>，扩展名沿用上传时的文件名（没有则用 bin）
      const name = String(document?.name ?? "");
      const dot = name.lastIndexOf(".");
      const ext = dot > 0 && dot < name.length - 1 ? name.slice(dot + 1) : "bin";
      files.set(fileId, { bytes: new Uint8Array(await document.arrayBuffer()), path: `documents/${fileId}.${ext}` });
      return jsonResponse(200, {
        ok: true,
        result: {
          message_id: nextMessageId++,
          chat: { id: Number(FAKE_CHAT_ID) },
          document: { file_id: fileId, file_unique_id: `uniq-${fileId}`, file_size: size },
        },
      });
    }

    if (apiPath === "getFile") {
      const fileId = url.searchParams.get("file_id");
      calls.push({ method: "getFile" });
      const file = files.get(fileId);
      if (!file) {
        return jsonResponse(400, { ok: false, error_code: 400, description: "Bad Request: wrong file identifier" });
      }
      return jsonResponse(200, {
        ok: true,
        result: {
          file_id: fileId,
          file_unique_id: `uniq-${fileId}`,
          file_size: file.bytes.byteLength,
          file_path: file.path,
        },
      });
    }

    if (filePath) {
      calls.push({ method: "download" });
      const file = [...files.values()].find((f) => f.path === filePath);
      return file ? new Response(file.bytes) : new Response("Not Found", { status: 404 });
    }

    calls.push({ method });
    return jsonResponse(404, { ok: false, error_code: 404, description: "Not Found" });
  };

  return { calls, fetchImpl };
}

/**
 * 每个测试一套独立的内存库 + 驱动 + Bot API mock
 */
async function setup(t) {
  const db = await createSQLiteAdapter(":memory:");
  // 迁移日志很吵，只在建表期间静音
  const originalLog = console.log;
  console.log = () => {};
  try {
    await ensureDatabaseReady({ db, env: {} });
  } finally {
    console.log = originalLog;
  }
  t.after(async () => {
    await db.db?.close?.().catch(() => {});
  });

  const api = createFakeTelegramBotApi();
  t.mock.method(globalThis, "fetch", api.fetchImpl);

  const driver = new TelegramStorageDriver(
    {
      id: CONFIG_ID,
      storage_type: "TELEGRAM",
      admin_id: ADMIN_ID,
      bot_token: FAKE_BOT_TOKEN,
      target_chat_id: FAKE_CHAT_ID,
    },
    "test-encryption-secret"
  );
  await driver.initialize();

  const mount = {
    id: MOUNT_ID,
    mount_path: MOUNT_PATH,
    storage_type: "TELEGRAM",
    storage_config_id: CONFIG_ID,
  };

  /** 驱动调用上下文（subPath 为挂载内相对路径） */
  const ctx = (subPath, extra = {}) => ({
    db,
    mount,
    path: `${MOUNT_PATH}${subPath}`,
    subPath,
    userIdOrInfo: ADMIN_ID,
    userType: UserType.ADMIN,
    ...extra,
  });

  const repo = new VfsNodesRepository(db, null);
  const getNode = (subPath) => repo.resolveNodeByPath({ ...OWNER, ...SCOPE, path: subPath });
  const manifestOf = (node) => JSON.parse(node.content_ref);

  return { db, api, driver, mount, ctx, getNode, manifestOf };
}

/** 读完描述符里的流并返回字节数组 */
async function readAll(descriptor) {
  const handle = await descriptor.getStream();
  const reader = handle.stream.getReader();
  const chunks = [];
  for (;;) {
    const { value, done } = await reader.read();
    if (done) break;
    chunks.push(Buffer.from(value));
  }
  await handle.close?.();
  return Buffer.concat(chunks);
}

const EMPTY = () => new Uint8Array(0);
const encode = (text) => new TextEncoder().encode(text);

test("上传 0 字节内容：不调用 Telegram API，落库 size=0 且 parts=[]", async (t) => {
  const h = await setup(t);
  const result = await h.driver.uploadFile("/empty.txt", EMPTY(), h.ctx("/empty.txt", { contentType: "text/plain" }));

  assert.equal(result.success, true);
  assert.match(result.storagePath, /^vfs:/);
  assert.deepEqual(h.api.calls, []);

  const node = await h.getNode("/empty.txt");
  assert.equal(node.node_type, "file");
  assert.equal(node.size, 0);
  assert.deepEqual(h.manifestOf(node).parts, []);

  // stat / 列目录都上报 size 0（不是未知大小）
  assert.equal((await h.driver.getFileInfo("/empty.txt", h.ctx("/empty.txt"))).size, 0);
  const listed = await h.driver.listDirectory("/", h.ctx("/"));
  assert.equal(listed.items.find((item) => item.name === "empty.txt").size, 0);
});

test("下载空文件：返回 0 字节流且不回源 Telegram（按路径与按 vfs:<id> 均可）", async (t) => {
  const h = await setup(t);
  const result = await h.driver.uploadFile("/empty.txt", EMPTY(), h.ctx("/empty.txt", { contentType: "text/plain" }));

  const descriptor = await h.driver.downloadFile("/empty.txt", h.ctx("/empty.txt"));
  assert.equal(descriptor.size, 0);
  assert.equal(descriptor.contentType, "text/plain");
  assert.equal((await readAll(descriptor)).byteLength, 0);
  // getStream 可重复调用，每次拿到新的空流
  assert.equal((await readAll(descriptor)).byteLength, 0);

  // storage-first：share 上传后只有 vfs:<id> 形式的 storagePath
  const byStoragePath = await h.driver.downloadFile(result.storagePath, { db: h.db });
  assert.equal(byStoragePath.size, 0);
  assert.equal((await readAll(byStoragePath)).byteLength, 0);

  assert.deepEqual(h.api.calls, []);
});

test("流式输入但实际 0 字节（声明大小 > 0）：同样落为空文件", async (t) => {
  const h = await setup(t);
  const emptyStream = new ReadableStream({ start: (controller) => controller.close() });

  const result = await h.driver.uploadFile("/empty.txt", emptyStream, h.ctx("/empty.txt", { contentLength: 4096 }));

  assert.equal(result.success, true);
  assert.deepEqual(h.api.calls, []);
  const node = await h.getNode("/empty.txt");
  assert.equal(node.size, 0);
  assert.deepEqual(h.manifestOf(node).parts, []);
});

test("占位文件 -> 同路径写入真实内容：原地覆盖同一节点，内容可下载", async (t) => {
  const h = await setup(t);
  const subPath = "/video.mp4.~#0"; // NAS 上传服务常见的占位文件名
  await h.driver.uploadFile(subPath, EMPTY(), h.ctx(subPath));
  const placeholder = await h.getNode(subPath);

  const content = encode("real content after the 0-byte placeholder");
  const result = await h.driver.uploadFile(subPath, content, h.ctx(subPath, { contentType: "video/mp4" }));

  assert.equal(result.success, true);
  // 只为非空内容发一次消息（外加驱动默认的上传后 getFile 校验）
  assert.deepEqual(
    h.api.calls.map((c) => `${c.method}:${c.size ?? ""}`),
    ["sendDocument:" + content.byteLength, "getFile:"]
  );

  const node = await h.getNode(subPath);
  assert.equal(node.id, placeholder.id);
  assert.equal(node.size, content.byteLength);
  assert.equal(node.mime_type, "video/mp4");
  assert.equal(h.manifestOf(node).parts.length, 1);

  const downloaded = await readAll(await h.driver.downloadFile(subPath, h.ctx(subPath)));
  assert.equal(downloaded.toString(), "real content after the 0-byte placeholder");
});

test("已有非空文件被覆盖为 0 字节：索引更新为空文件，下载得到 0 字节", async (t) => {
  const h = await setup(t);
  await h.driver.uploadFile("/note.txt", encode("hello"), h.ctx("/note.txt"));
  const before = await h.getNode("/note.txt");
  assert.equal(before.size, 5);

  await h.driver.uploadFile("/note.txt", EMPTY(), h.ctx("/note.txt"));

  const after = await h.getNode("/note.txt");
  assert.equal(after.id, before.id);
  assert.equal(after.size, 0);
  assert.deepEqual(h.manifestOf(after).parts, []);
  const descriptor = await h.driver.downloadFile("/note.txt", h.ctx("/note.txt"));
  assert.equal(descriptor.size, 0);
  assert.equal((await readAll(descriptor)).byteLength, 0);
  // 全程只有第一次（非空）上传发过消息
  assert.equal(h.api.calls.filter((c) => c.method === "sendDocument").length, 1);
});

test("删除空文件：只删索引，不调用 Telegram API", async (t) => {
  const h = await setup(t);
  await h.driver.uploadFile("/empty.txt", EMPTY(), h.ctx("/empty.txt"));

  const ctx = h.ctx("/empty.txt", { paths: [`${MOUNT_PATH}/empty.txt`] });
  const result = await h.driver.batchRemoveItems(["/empty.txt"], ctx);

  assert.equal(result.success, 1);
  assert.equal(await h.getNode("/empty.txt"), null);
  assert.deepEqual(h.api.calls, []);
  await assert.rejects(() => h.driver.downloadFile("/empty.txt", h.ctx("/empty.txt")), (err) => err?.status === 404);
});

test("重命名 / 复制空文件：size 保持为 0（不被当作未知大小）", async (t) => {
  const h = await setup(t);
  await h.driver.uploadFile("/dir/empty.txt", EMPTY(), h.ctx("/dir/empty.txt"));
  const pathCtx = (oldPath, newPath) => ({ ...h.ctx(oldPath), oldPath: `${MOUNT_PATH}${oldPath}`, newPath: `${MOUNT_PATH}${newPath}` });
  const copyCtx = (sourcePath, targetPath) => ({
    ...h.ctx(sourcePath),
    sourcePath: `${MOUNT_PATH}${sourcePath}`,
    targetPath: `${MOUNT_PATH}${targetPath}`,
  });

  // 目录复制（递归拷贝子节点）
  const dirCopied = await copyItem(h.driver, "/dir", "/dir-copy", copyCtx("/dir", "/dir-copy"));
  assert.equal(dirCopied.status, "success");
  assert.equal((await h.getNode("/dir-copy/empty.txt")).size, 0);

  await renameItem(h.driver, "/dir/empty.txt", "/dir/renamed.txt", pathCtx("/dir/empty.txt", "/dir/renamed.txt"));
  assert.equal((await h.getNode("/dir/renamed.txt")).size, 0);

  // 单文件复制
  const copied = await copyItem(h.driver, "/dir/renamed.txt", "/dir/copy.txt", copyCtx("/dir/renamed.txt", "/dir/copy.txt"));
  assert.equal(copied.status, "success");
  const copyNode = await h.getNode("/dir/copy.txt");
  assert.equal(copyNode.size, 0);
  assert.deepEqual(h.manifestOf(copyNode).parts, []);

  assert.deepEqual(h.api.calls, []);
});

test("分片会话没有任何分片（汇总 0 字节）：完成时落为空文件", async (t) => {
  const h = await setup(t);
  const { id: uploadId } = await createUploadSessionRecord(h.db, {
    userIdOrInfo: ADMIN_ID,
    userType: UserType.ADMIN,
    storageType: "TELEGRAM",
    storageConfigId: CONFIG_ID,
    mountId: MOUNT_ID,
    fsPath: `${MOUNT_PATH}/dir/zero.bin`,
    source: "FS",
    fileName: "zero.bin",
    fileSize: 0,
    mimeType: "application/octet-stream",
    checksum: null,
    fingerprintAlgo: null,
    fingerprintValue: null,
    strategy: "single_session",
    partSize: 5 * 1024 * 1024,
    totalParts: 0,
    bytesUploaded: 0,
    uploadedParts: 0,
    nextExpectedRange: "0-",
    providerUploadId: null,
    providerUploadUrl: null,
    providerMeta: null,
    status: "initiated",
    expiresAt: null,
  });

  const result = await h.driver.completeFrontendMultipartUpload("/dir", {
    uploadId,
    fileName: "zero.bin",
    fileSize: 0,
    mount: h.mount,
    db: h.db,
    userIdOrInfo: ADMIN_ID,
    userType: UserType.ADMIN,
  });

  assert.equal(result.success, true);
  const node = await h.getNode("/dir/zero.bin");
  assert.equal(node.size, 0);
  assert.deepEqual(h.manifestOf(node).parts, []);
  const descriptor = await h.driver.downloadFile("/dir/zero.bin", h.ctx("/dir/zero.bin"));
  assert.equal(descriptor.size, 0);
  assert.equal((await readAll(descriptor)).byteLength, 0);
  assert.deepEqual(h.api.calls, []);
});

test("manifest 缺失 parts 的节点仍视为损坏：抛 TELEGRAM_MISSING_MANIFEST", async (t) => {
  const h = await setup(t);
  await new VfsNodesRepository(h.db, null).createFileNode({
    ...OWNER,
    ...SCOPE,
    name: "broken.txt",
    mimeType: "text/plain",
    size: 3,
    storageType: "TELEGRAM",
    contentRef: { kind: "telegram_manifest_v1", storage_type: "TELEGRAM" },
  });

  await assert.rejects(
    () => h.driver.downloadFile("/broken.txt", h.ctx("/broken.txt")),
    (err) => err?.code === "DRIVER_ERROR.TELEGRAM_MISSING_MANIFEST"
  );
});

test("回归：非空文件仍正常发送到 Telegram（单分片 manifest）并可完整下载", async (t) => {
  const h = await setup(t);
  const content = encode("x".repeat(36)); // 诊断时实测可通过的 36 字节
  const result = await h.driver.uploadFile("/data.bin", content, h.ctx("/data.bin"));

  assert.equal(result.success, true);
  assert.deepEqual(
    h.api.calls.map((c) => `${c.method}:${c.size ?? ""}`),
    ["sendDocument:36", "getFile:"]
  );

  const node = await h.getNode("/data.bin");
  assert.equal(node.size, 36);
  const parts = h.manifestOf(node).parts;
  assert.equal(parts.length, 1);
  assert.equal(parts[0].size, 36);
  assert.ok(parts[0].file_id);

  const descriptor = await h.driver.downloadFile("/data.bin", h.ctx("/data.bin"));
  assert.equal(descriptor.size, 36);
  const downloaded = await readAll(descriptor);
  assert.equal(downloaded.byteLength, 36);
  assert.deepEqual([...downloaded], [...content]);
  // getFile 两次是既有行为：上传后校验走未缓存的 getFileInfo，下载解析 file_path 时再查一次
  assert.deepEqual(
    h.api.calls.map((c) => c.method),
    ["sendDocument", "getFile", "getFile", "download"]
  );
});

test("下载 URL：file_path 里的 # ? 空格等字符会被百分号编码，路径不被截断", () => {
  const driver = { botToken: FAKE_BOT_TOKEN };
  const prefix = `https://api.telegram.org/file/bot${FAKE_BOT_TOKEN}/`;

  // NAS 上传时的占位文件名形如 xxx.~#0，Telegram 的 file_path 会沿用扩展名 "~#0"
  const url = buildBotFileUrl(driver, "documents/file_1.~#0");
  assert.equal(url, `${prefix}documents/file_1.~%230`);
  // 不编码的话，# 之后会被当成 fragment 丢掉
  const parsed = new URL(url);
  assert.equal(parsed.hash, "");
  assert.equal(decodeURIComponent(parsed.pathname.slice(`/file/bot${FAKE_BOT_TOKEN}/`.length)), "documents/file_1.~#0");

  assert.equal(buildBotFileUrl(driver, "documents/a b/c?d.bin"), `${prefix}documents/a%20b/c%3Fd.bin`);
  // URL 安全字符保持原样，开头的 / 会被去掉
  assert.equal(buildBotFileUrl(driver, "/documents/file_2.-_~.tar.gz"), `${prefix}documents/file_2.-_~.tar.gz`);
});

test("以 xxx.~#0 为名上传的内容可以下载（NAS 占位文件名，file_path 含 #）", async (t) => {
  const h = await setup(t);
  const subPath = "/video.mp4.~#0";
  const content = encode("content uploaded under the NAS placeholder name");

  const result = await h.driver.uploadFile(subPath, content, h.ctx(subPath, { contentType: "video/mp4" }));
  assert.equal(result.success, true);

  const descriptor = await h.driver.downloadFile(subPath, h.ctx(subPath));
  assert.equal(descriptor.size, content.byteLength);
  assert.deepEqual([...(await readAll(descriptor))], [...content]);
});
