import { strict as assert } from "node:assert";
import { binary, text, u } from "./fixtures.mjs";
import {
  Gear, bound, components, endsGroup, filesystemBounds as limits, pageExtent, partCount,
} from "./filesystem.mjs";

function fields({ schema, content, entries, spans, height, children, total }) {
  switch (schema) {
    case "inline-file":
    case "data":
      return [u(content.length), content];
    case "directory":
    case "directory-leaf":
      return [u(entries.length), ...entries.flatMap(({ name, kind, cid }) => {
        assert(kind === "file" || kind === "directory");
        return [text(name), binary((kind === "file" ? "0000" : "0100") + cid)];
      })];
    case "directory-index":
      return [u(height), u(spans.length), ...spans.flatMap(({ names, first, last, cid }) => [
        u(names), text(first), text(last), binary("00" + cid),
      ])];
    case "flat-file":
    case "file-index":
      return [
        ...(schema === "flat-file" ? [] : [u(height)]), u(total), u(children.length),
        ...children.flatMap(({ length, width, parts, cid }) => [
          u(length), ...(height > 1 ? [u(width), u(parts)] : []), binary("00" + cid),
        ]),
      ];
    default:
      assert.fail(`No encoder for ${schema}`);
  }
}

// Reconstruct from logical fields alone, without the example's links or raw hex.
export function encode(reader, value) {
  const { ENVELOPE, CODEC, NAMESPACED } = reader.objects.ids;
  const references = value.entries ?? value.spans ?? value.children ?? [];
  const links = [...new Set(references.map(ref => ref.cid))].sort();
  return Buffer.concat([
    binary(ENVELOPE), u(links.length), ...links.map(binary), binary(CODEC + NAMESPACED + "0000"),
    binary(reader.namespace), text(value.schema), u(1), ...fields(value),
  ]);
}

export function numberedEntries(start, count, cid) {
  return Array.from({ length: count }, (_, i) => ({
    name: "n" + String(start + i).padStart(7, "0"), kind: "file", cid,
  }));
}

export class FilesystemBuild {
  objects = new Map();

  constructor(reader) {
    this.reader = reader;
  }

  put(value) {
    const raw = encode(this.reader, value);
    const cid = this.reader.objects.cid(raw);
    if (this.objects.has(cid)) assert(this.objects.get(cid).equals(raw));
    else this.objects.set(cid, raw);
    return cid;
  }

  file(buffers) {
    let size = 0n;
    for (const [content, copies] of buffers) {
      assert(Buffer.isBuffer(content) && Number.isSafeInteger(copies) && copies >= 0);
      size += BigInt(content.length) * BigInt(copies);
      bound("FileBytes", size, "build");
    }
    const total = Number(size);
    if (total <= limits.InlineBytes) {
      const chunks = buffers.flatMap(([bytes, n]) => bytes.length ? Array(n).fill(bytes) : []);
      return this.put({ schema: "inline-file", content: Buffer.concat(chunks) });
    }

    const parts = [];
    const pending = Buffer.alloc(limits.DataBytes);
    const splitter = new Gear();
    const emit = length => {
      const cid = this.put({ schema: "data", content: pending.subarray(0, length) });
      parts.push({ length, cid });
    };
    for (const [bytes, copies] of buffers) {
      if (!bytes.length) continue;
      for (let copy = 0; copy < copies; copy++) {
        const fresh = splitter.size === 0;
        const before = parts.length;
        for (const byte of bytes) {
          const offset = splitter.size;
          pending[offset] = byte;
          if (splitter.push(byte)) emit(offset + 1);
        }
        // Only repeat a run whose two boundaries are known Gear resets.
        if (fresh && splitter.size === 0) {
          const run = parts.slice(before);
          for (let i = copy + 1; i < copies; i++) parts.push(...run);
          break;
        }
      }
    }
    if (splitter.size) emit(splitter.size);
    bound("FileParts", parts.length, "build");
    if (parts.length <= limits.FlatParts && total <= limits.FlatBytes) {
      return this.put({ schema: "flat-file", total, children: parts });
    }

    let level = parts;
    for (let height = 1; ; height++) {
      bound("FileHeight", height, "build");
      if (level.length <= limits.FileWidth) {
        return this.put({ schema: "file-index", height, total, children: level });
      }
      const next = [];
      let start = 0;
      for (let end = 1; end <= level.length; end++) {
        if (end < level.length && !endsGroup(end - start, level[end - 1].cid)) continue;
        const children = level.slice(start, end);
        const length = children.reduce((sum, child) => sum + child.length, 0);
        const cid = this.put({ schema: "file-index", height, total: length, children });
        next.push({ length, width: children.length, parts: partCount(children), cid });
        start = end;
      }
      level = next;
    }
  }

  numbered(count) {
    assert(Number.isSafeInteger(count) && count >= 0);
    bound("DirectoryNames", count, "build");
    if (!count) return this.put({ schema: "directory", entries: [] });
    const empty = this.file([]);
    return this.pack(count, (start, n) => numberedEntries(start, n, empty));
  }

  directory(entries) {
    bound("DirectoryNames", entries.length, "build");
    const names = new Set();
    const kinds = new Map();
    for (const { name, kind, cid } of entries) {
      assert.equal(components(name).length, 1);
      assert(!names.has(name.toLowerCase()), `Duplicate name: ${name}`);
      names.add(name.toLowerCase());
      if (kinds.has(cid)) assert.equal(kinds.get(cid), kind);
      kinds.set(cid, kind);
    }
    const sorted = entries.toSorted((a, b) => a.name < b.name ? -1 : a.name > b.name ? 1 : 0);
    return this.pack(sorted.length, (start, n) => sorted.slice(start, start + n));
  }

  // The million-name example supplies one page at a time.
  pack(count, take) {
    if (count <= limits.DirectoryEntries) {
      return this.put({ schema: "directory", entries: take(0, count) });
    }
    const page = value => ({ ...pageExtent(value), cid: this.put(value) });
    let level = [];
    for (let start = 0; start < count; start += limits.LeafEntries) {
      const entries = take(start, Math.min(limits.LeafEntries, count - start));
      level.push(page({ schema: "directory-leaf", entries }));
    }
    for (let height = 1; level.length > 1; height++) {
      bound("DirectoryHeight", height, "build");
      const next = [];
      for (let i = 0; i < level.length; i += limits.DirectoryWidth) {
        const spans = level.slice(i, i + limits.DirectoryWidth);
        next.push(page({ schema: "directory-index", height, spans }));
      }
      level = next;
    }
    return level[0].cid;
  }

  chain(path) {
    const names = components(path);
    let cid = this.file([]);
    let kind = "file";
    for (const name of names.reverse()) {
      cid = this.put({ schema: "directory", entries: [{ name, kind, cid }] });
      kind = "directory";
    }
    return cid;
  }
}
