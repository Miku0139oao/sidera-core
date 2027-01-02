#!/usr/bin/env node
// Adds the entries of a previous SHA256SUMS manifest to a new one, for files
// the new manifest does not list.
import fs from "node:fs";

const [target, previous] = process.argv.slice(2);
const entryPattern = /^[0-9a-f]{64} [ *](.+)$/;

function read(path) {
  const entries = new Map();
  for (const line of fs.readFileSync(path, "utf8").split(/\r?\n/)) {
    if (line === "") continue;
    const match = entryPattern.exec(line);
    if (!match) throw new Error(`${path}: malformed checksum line: ${line}`);
    entries.set(match[1].replace(/^\.\//, ""), line);
  }
  return entries;
}

const merged = new Map([...read(previous), ...read(target)]);
const names = [...merged.keys()].sort();
fs.writeFileSync(target, names.map((name) => `${merged.get(name)}\n`).join(""));
