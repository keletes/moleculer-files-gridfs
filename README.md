# moleculer-files-gridfs

GridFS driver for [`@keletes/moleculer-files`](https://github.com/keletes/moleculer-files), on the **current `mongodb` driver (6.x)**:
it uses *your* `mongodb` dependency, one driver in the tree. TypeScript, compiled output and declarations included.

## Install

Published to GitHub Packages as `@keletes/moleculer-files-gridfs` (compiled output included). Add `@keletes:registry=https://npm.pkg.github.com` to your `.npmrc` and authenticate with a token that has `read:packages`.

```json
"@keletes/moleculer-files-gridfs": "^X.Y.Z",
"@keletes/moleculer-files": "^0.5.0",
"mongodb": "^6.21.0",
"moleculer": "^0.14.32"
```

Node >= 22. `mongodb`, `moleculer` and `@keletes/moleculer-files` are peer dependencies.

## Usage

```ts
import FilesService from "@keletes/moleculer-files";
import GridFs from "@keletes/moleculer-files-gridfs"; // or { GridFSAdapter }

export default {
	name: "cad",
	mixins: [FilesService],
	adapter: new GridFs(process.env.MONGO_SERVER!, {}), // uri, MongoClientOptions
	collection: "cad", // GridFS bucket name, default "fs"
};
```

After connecting, `this.adapter.client`, `.db` and `.bucketFS` are the driver objects, for anything the mixin does not cover.

## Behaviour

- **Addressing and versions.** A file is addressed by `filename` (`meta.filename`, else `meta.id`, else a random UUID). Saving an existing name adds a revision
  (`metadata.version`, `"1"`, `"2"`, ...); `get` returns the newest. `meta` (minus `$multipart`) is stored as the file's `metadata`; `contentType` comes from `meta.contentType`, else the extension.
- **`find`/`count`/`list`.** Params other than `limit`, `offset`, `sort`, `query`, `fields`, ... are a GridFS filter on the `<bucket>.files` documents (for example `{ "metadata.parameters.color": "red" }`, `$or`).
  `sort` defaults to newest revision first.
- **Per-file listing (`find({ prefix })`).** With a string `prefix`, `find` returns one entry per file instead of one per revision: filenames starting with `prefix` (literal, regex characters are escaped),
  the latest revision of each (numeric `metadata.version` order), sorted by filename, each entry being that revision's `files` document with `_id` set to the filename. That is what `findFiles({ prefix })` of
  `@keletes/moleculer-files` (>= 0.5) reads as the file id, so ids from `findFiles` feed `stat`, `findById` and `removeFiles`. Other params still filter the revisions before the latest is picked; `limit`/`offset` page
  the per-file list, `sort` is ignored. Without `prefix`, `find` is unchanged (every revision, `ObjectId` `_id`).
- **`removeMany(filenames)`.** Used by `removeFiles`: deletes every revision of each filename and its chunks in two bulk deletes; resolves to the filenames that existed, unknown ones are ignored.
- **`remove`.** By GridFS `_id` (hex string) when one matches, otherwise every revision of the file named `id`. Missing file: 404.
- **`stat(id)`.** Optional adapter method: `{ filename, contentType, size, metadata }` of the latest revision of the file named `id` (`size` is the GridFS `length`), `undefined` when missing. Metadata is stored as native BSON, so values keep their types and need no encoding.
- **`save` / `updateById`.** Resolve to the stored revision's `FileDetails`: `id` (its GridFS `_id`, hex), `filename`, `contentType`, `size` (bytes written) and `metadata` (including the `version` set).
- **Streams.** `save` pipes with backpressure; if the source stream fails the half-written upload (chunks) is aborted. `get` returns the driver's download stream; read errors are emitted on it.
- `disconnect` closes the MongoDB client.

### Version fencing and whole-file operations

- **Unique index.** `connect()` creates (idempotently) a unique index on `{ filename, metadata.version }` in `<bucket>.files`, partial: only documents that have a `metadata.version`, so legacy versionless
  documents never block it. If it cannot be built because duplicates already exist, an error is logged and the adapter keeps working without it (the `expectedVersion` check still applies, but two racing saves are then no longer refused).
- **`save(stream, { expectedVersion })`.** `expectedVersion` (string or number, never stored in the metadata): `"0"` requires that no revision of the name exists, `"N"` that the newest revision is N, absent means no check.
  A failed check, or losing the race for the next revision at the unique index, throws `VersionConflictError` and aborts the upload, leaving no chunks.
- **`VersionConflictError`** (exported): `code` 409, type `ERR_VERSION_CONFLICT`, with `filename`, `expectedVersion` and `currentVersion` (`"0"` when the file does not exist), also in `data`.
- **`restore(filename, version, meta?)`.** Saves the bytes of that revision again as a new revision; its metadata is the old revision's merged with `meta`, plus `restoredFrom: version`. It goes through `save`, so numbering and
  `meta.expectedVersion` apply. An unknown revision throws `FileNotFoundError`.
- **`rename(filename, newFilename, { expectedVersion? })`.** Moves every revision to the new name with one `updateMany`; resolves to `{ filename: newFilename }`. Throws `FileNotFoundError` when the source has no revision and
  `VersionConflictError` when `newFilename` already has any revision (reported with `expectedVersion: "0"`) or when `expectedVersion` is not the newest revision of the source.
- **Removing a whole file.** `removeMany([filename])` deletes every revision of the file and its chunks.

### Changes from 0.1.x

Same public API (default export, `bucketFS`/`db`/`client`). Fixes: `updateById` (used by the `update` action) crashed on the id string; `remove` did not await the deletion
(unhandled rejections) and never reported a missing file; `find` returned the error object instead of throwing; `count` was a stub, so `list` had no total;
`limit`/`offset`/`sort` were treated as filter fields; the client was never closed. `uuid`, `is-stream` dependencies dropped.
