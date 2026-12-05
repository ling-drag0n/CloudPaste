/**
 * WebDAV PROPFIND 对非集合资源（文件）的行为
 *
 * 背景：fnOS/rclone 等 NAS 客户端上传时，先 PUT 0 字节占位文件，随即对占位文件
 * 路径发 PROPFIND 且 Depth:1 做校验。修复前 handleStoragePropfind 对 Depth:1
 * 无条件调用 listDirectory，而各存储驱动对"用列目录接口访问文件路径"会抛校验
 * 错误（Telegram: ValidationError("目标不是目录")；本地驱动: ENOTDIR），错误
 * 映射又把它归入 500 —— 客户端误判为服务器故障无限重试，上传卡死。
 *
 * 按 RFC 4918 §9.1：对非集合资源的 Depth 头应被忽略，语义等同 Depth:0。
 */
import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { NotFoundError, AuthorizationError, ValidationError } from "../../src/http/errors.js";

// propfind.js 的依赖链上有以 .js 后缀引用 .ts 文件的情况
// （FileSystem.js -> tasks/JobTypeCatalog.js，磁盘上是 JobTypeCatalog.ts），
// 纯 node 解析不了，后端平时以 tsx 运行。这里先注册 tsx 的 loader，再动态导入被测模块，
// 使 `npm test`（node --test）无需额外参数即可运行本文件。
import { register } from "tsx/esm/api";
register();

const { handleStoragePropfind } = await import("../../src/webdav/methods/propfind.js");

const USER = "test-user";
const USER_TYPE = "admin";
const MODIFIED = "2026-12-05T10:00:00.000Z";

const fileInfo = (overrides = {}) => ({
  isDirectory: false,
  name: "a.txt",
  size: 15,
  modified: MODIFIED,
  created: MODIFIED,
  ...overrides,
});

const reqInfo = (depth) => ({ type: "allprop", properties: [], include: [], depth });

// 只挂载 handleStoragePropfind 用到的两个接口，并记录调用次数
function makeFakeFileSystem({ getFileInfo, listDirectory = null }) {
  const calls = { getFileInfo: 0, listDirectory: 0 };
  return {
    calls,
    async getFileInfo(path, userIdOrInfo, userType) {
      calls.getFileInfo++;
      return getFileInfo(path, userIdOrInfo, userType);
    },
    async listDirectory(path, userIdOrInfo, userType) {
      calls.listDirectory++;
      if (!listDirectory) throw new Error("本用例不应调用 listDirectory");
      return listDirectory(path, userIdOrInfo, userType);
    },
  };
}

const countResponses = (xml) => (xml.match(/<D:response>/g) || []).length;
const contentLengthOf = (xml, fragment) => {
  const m = String(xml)
    .split("</D:response>")
    .find((block) => block.includes(fragment))
    ?.match(/<D:getcontentlength>(\d+)</);
  return m ? m[1] : null;
};

describe("PROPFIND Depth:1 对文件路径（RFC 4918：非集合资源忽略 Depth）", () => {
  test("指向已存在的文件：返回 207，只含该文件自身，不调用 listDirectory", async () => {
    const fs = makeFakeFileSystem({ getFileInfo: async () => fileInfo({ size: 15 }) });
    const res = await handleStoragePropfind(fs, "/telegram/a.txt", reqInfo("1"), USER, USER_TYPE);

    assert.equal(res.status, 207);
    const xml = await res.text();
    assert.equal(countResponses(xml), 1);
    assert.ok(xml.includes("<D:href>/dav/telegram/a.txt</D:href>"), "href 应为该文件且不带尾部斜杠");
    assert.equal(contentLengthOf(xml, "/dav/telegram/a.txt"), "15");
    assert.ok(!xml.includes("<D:collection/>"), "文件不应带集合标记");
    assert.equal(fs.calls.listDirectory, 0);
  });

  test("指向 0 字节占位文件（fnOS 上传场景）：返回 207，getcontentlength 为 0", async () => {
    const fs = makeFakeFileSystem({ getFileInfo: async () => fileInfo({ name: "p.~#0", size: 0 }) });
    const res = await handleStoragePropfind(fs, "/telegram/p.~#0", reqInfo("1"), USER, USER_TYPE);

    assert.equal(res.status, 207);
    const xml = await res.text();
    assert.equal(countResponses(xml), 1);
    // href 必须经过百分号编码（encodeUriPath），# 不能裸露在 href 里
    assert.ok(xml.includes("<D:href>/dav/telegram/p.~%230</D:href>"), "href 应为百分号编码后的路径");
    assert.equal(contentLengthOf(xml, "/dav/telegram/p.~%230"), "0");
    assert.equal(fs.calls.listDirectory, 0);
  });

  test("指向目录：保持现有列目录行为，返回 207 且含子项", async () => {
    const fs = makeFakeFileSystem({
      getFileInfo: async () => fileInfo({ isDirectory: true, name: "dir", size: null }),
      listDirectory: async () => ({
        path: "/telegram/dir",
        type: "directory",
        isDirectory: true,
        name: "dir",
        items: [fileInfo({ path: "/telegram/dir/child.txt", name: "child.txt", size: 7 })],
      }),
    });
    const res = await handleStoragePropfind(fs, "/telegram/dir", reqInfo("1"), USER, USER_TYPE);

    assert.equal(res.status, 207);
    const xml = await res.text();
    assert.equal(countResponses(xml), 2, "目录自身 + 1 个子项");
    assert.ok(xml.includes("<D:collection/>"));
    assert.ok(xml.includes("child.txt"));
    assert.equal(fs.calls.listDirectory, 1);
  });

  test("指向不存在的路径：404（rclone 依赖 404 判断新建/覆盖）", async () => {
    const fs = makeFakeFileSystem({ getFileInfo: async () => { throw new NotFoundError("路径不存在"); } });
    const res = await handleStoragePropfind(fs, "/telegram/missing.txt", reqInfo("1"), USER, USER_TYPE);

    assert.equal(res.status, 404);
  });

  test("Depth:0 指向文件（回归）：207 且只含该文件", async () => {
    const fs = makeFakeFileSystem({ getFileInfo: async () => fileInfo({ size: 15 }) });
    const res = await handleStoragePropfind(fs, "/telegram/a.txt", reqInfo("0"), USER, USER_TYPE);

    assert.equal(res.status, 207);
    const xml = await res.text();
    assert.equal(countResponses(xml), 1);
    assert.equal(fs.calls.listDirectory, 0);
  });

  test("Depth: infinity：403（既有行为）", async () => {
    const fs = makeFakeFileSystem({ getFileInfo: async () => fileInfo() });
    const res = await handleStoragePropfind(fs, "/telegram/a.txt", reqInfo("infinity"), USER, USER_TYPE);

    assert.equal(res.status, 403);
    assert.equal(fs.calls.getFileInfo, 0);
  });
});

describe("PROPFIND 错误映射（按错误类精确映射，不再仅按消息子串）", () => {
  test("listDirectory 抛 ValidationError(\"目标不是目录\")：400 而非 500", async () => {
    const fs = makeFakeFileSystem({
      getFileInfo: async () => fileInfo({ isDirectory: true, name: "dir", size: null }),
      listDirectory: async () => { throw new ValidationError("目标不是目录"); },
    });
    const res = await handleStoragePropfind(fs, "/telegram/dir", reqInfo("1"), USER, USER_TYPE);

    assert.equal(res.status, 400);
  });

  test("权限错误：403", async () => {
    const fs = makeFakeFileSystem({ getFileInfo: async () => { throw new AuthorizationError("没有权限访问此路径"); } });
    const res = await handleStoragePropfind(fs, "/telegram/a.txt", reqInfo("1"), USER, USER_TYPE);

    assert.equal(res.status, 403);
  });

  test("未携带状态码的普通错误（如本地驱动 ENOTDIR 这类原生错误）：500", async () => {
    const fs = makeFakeFileSystem({ getFileInfo: async () => { throw new Error("ENOTDIR: not a directory"); } });
    const res = await handleStoragePropfind(fs, "/telegram/a.txt", reqInfo("1"), USER, USER_TYPE);

    assert.equal(res.status, 500);
  });

  test("旧式错误只带消息、不带类/状态：消息含\"不存在\"仍映射 404（向后兼容兜底）", async () => {
    const fs = makeFakeFileSystem({ getFileInfo: async () => { throw new Error("文件不存在"); } });
    const res = await handleStoragePropfind(fs, "/telegram/a.txt", reqInfo("1"), USER, USER_TYPE);

    assert.equal(res.status, 404);
  });
});
