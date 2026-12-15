import { randomUUID } from "node:crypto";
import { pipeline } from "node:stream/promises";
import { GridFSBucket, MongoClient, ObjectId } from "mongodb";
import type { CollationOptions, Db, Document, Filter, GridFSFile, MongoClientOptions, Sort } from "mongodb";
import mime from "mime-types";
import { Errors } from "moleculer";
import type { Service, ServiceBroker } from "moleculer";
import { FileNotFoundError } from "@keletes/moleculer-files";
import type { AdapterSchema, FileDetails, QueryParams } from "@keletes/moleculer-files";

const { MoleculerError, ServiceSchemaError } = Errors;

/** Newest revision first. Revisions of a file share its `filename`, `metadata.version` counts them. */
const LATEST_FIRST: Sort = { "metadata.version": -1 };

/** `metadata.version` is a string: without numeric collation "10" sorts below "9". */
const NUMERIC: CollationOptions = { locale: "en", numericOrdering: true };

/** Find options sorting by `sort`, with numeric collation when the sort involves `metadata.version`. */
const sorted = (sort: Sort, extra: { limit?: number; skip?: number } = {}) => ({
	sort,
	...extra,
	...(typeof sort === "object" && "metadata.version" in sort ? { collation: NUMERIC } : {}),
});

/** Thrown when a revision check (`expectedVersion`) fails, or when another writer took the revision first. */
export class VersionConflictError extends MoleculerError {
	constructor(
		public filename: string,
		public expectedVersion: string,
		public currentVersion: string,
	) {
		super(
			`Version conflict on "${filename}": expected ${expectedVersion}, current ${currentVersion}`,
			409,
			"ERR_VERSION_CONFLICT",
			{ filename, expectedVersion, currentVersion },
		);
	}
}

const isDuplicateKey = (err: unknown) => (err as { code?: number } | null)?.code === 11000;

const escapeRegExp = (text: string) => text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

const isReadable = (value: unknown): value is NodeJS.ReadableStream =>
	typeof value === "object" && value !== null && typeof (value as { pipe?: unknown }).pipe === "function";

/** Params the moleculer-files actions add on top of the GridFS filter. */
const QUERY_KEYS = ["limit", "offset", "sort", "fields", "populate", "search", "searchFields", "page", "pageSize", "query"];

/**
 * GridFS storage driver for moleculer-files.
 *
 * The bucket is named after `collection` in the service schema (default `fs`). Files are addressed by `filename`
 * and are versioned: saving an existing filename adds a revision (`metadata.version`), reads return the latest.
 */
export class GridFSAdapter implements AdapterSchema {
	broker!: ServiceBroker;
	bucketFS!: GridFSBucket;
	bucketName = "fs";
	client!: MongoClient;
	db!: Db;
	dbName?: string;
	service!: Service;
	uri: string;
	opts: MongoClientOptions;

	constructor(uri: string, opts: MongoClientOptions = {}) {
		this.uri = uri;
		this.opts = opts;
	}

	init(broker: ServiceBroker, service: Service) {
		this.broker = broker;
		this.service = service;
		this.bucketName = this.service.schema.collection || "fs";

		if (!this.uri) {
			throw new ServiceSchemaError("Missing `uri` definition!", undefined);
		}
	}

	async connect() {
		const client = new MongoClient(this.uri, this.opts);
		try {
			await client.connect();
		} catch (err) {
			await client.close().catch(() => undefined);
			throw err;
		}
		this.client = client;
		this.db = client.db(this.dbName ?? client.options.dbName);
		this.bucketFS = new GridFSBucket(this.db, { bucketName: this.bucketName });

		// Two saves of one name must never share a revision. Partial, so documents without a version never block it.
		// With existing duplicates it cannot be built: log it and go on, the fence then relies on the check alone.
		await this.files
			.createIndex(
				{ filename: 1, "metadata.version": 1 },
				{ unique: true, partialFilterExpression: { "metadata.version": { $exists: true } } },
			)
			.catch((err) => this.service.logger.error("Could not create the unique (filename, metadata.version) index.", err));

		this.service.logger.info("GridFS adapter has connected successfully.");

		/* istanbul ignore next */
		client.on("close", () => this.service.logger.warn("MongoDB adapter has disconnected."));
		/* istanbul ignore next */
		client.on("error", (err) => this.service.logger.error("MongoDB error.", err));
	}

	async disconnect() {
		await this.client?.close();
	}

	/** Splits the action params into the GridFS filter and the paging/sorting options. */
	private get files() {
		return this.db.collection(`${this.bucketName}.files`);
	}

	/** Newest revision of `filename` and its version as a string (`"0"` when there is none). */
	private async newest(filename: string) {
		const [latest] = await this.bucketFS.find({ filename }, sorted(LATEST_FIRST, { limit: 1 })).toArray();
		return { latest, version: latest ? String(parseInt(latest.metadata?.version) || 0) : "0" };
	}

	/** Throws `VersionConflictError` unless the newest revision of `filename` is `expected` (`"0"`: there is none). */
	private async fence(filename: string, expected: string | number) {
		const want = String(expected);
		const { latest, version } = await this.newest(filename);
		if (want === "0" ? latest : version !== want) throw new VersionConflictError(filename, want, version);
		return version;
	}

	private parse(params: QueryParams = {}) {
		const filter: Record<string, unknown> = {};
		for (const [key, value] of Object.entries(params)) {
			if (!QUERY_KEYS.includes(key)) filter[key] = value;
		}
		Object.assign(filter, params.query);

		let sort: Sort = LATEST_FIRST;
		if (Array.isArray(params.sort) && params.sort.length > 0) {
			sort = Object.fromEntries(
				params.sort.filter(Boolean).map((s) => (s.startsWith("-") ? [s.slice(1), -1] : [s, 1])),
			);
		}

		return {
			filter: filter as Filter<GridFSFile>,
			sort,
			limit: typeof params.limit === "number" && params.limit > 0 ? params.limit : 0,
			skip: typeof params.offset === "number" && params.offset > 0 ? params.offset : 0,
		};
	}

	/**
	 * File entries (GridFS `files` documents) matching the filter in `params`, every revision.
	 *
	 * With a string `prefix` the listing is per file instead: the entries whose `filename` starts with `prefix`
	 * (taken literally) and that match the rest of the filter, reduced to the latest revision of each filename,
	 * ordered by filename. Each entry is that revision's `files` document with `_id` replaced by the filename, the
	 * id `stat`, `findById` and `removeById` take. `limit`/`offset` page that list; `sort` is ignored.
	 */
	async find(params?: QueryParams): Promise<GridFSFile[]> {
		const { filter, sort, limit, skip } = this.parse(params);
		const prefix = (params as { prefix?: unknown } | undefined)?.prefix;
		if (typeof prefix !== "string") return this.bucketFS.find(filter, sorted(sort, { limit, skip })).toArray();

		const { prefix: _prefix, ...rest } = filter as Record<string, unknown>;
		const match = { $and: [rest, { filename: { $regex: `^${escapeRegExp(prefix)}` } }] };
		const pipeline: Document[] = [
			{ $match: match },
			{ $sort: LATEST_FIRST },
			{ $group: { _id: "$filename", file: { $first: "$$ROOT" } } },
			{ $sort: { _id: 1 } },
			...(skip ? [{ $skip: skip }] : []),
			...(limit ? [{ $limit: limit }] : []),
			{ $replaceRoot: { newRoot: { $mergeObjects: ["$file", { _id: "$_id" }] } } },
		];
		return this.files.aggregate(pipeline, { collation: NUMERIC }).toArray() as Promise<GridFSFile[]>;
	}

	/** Number of file entries (revisions included) matching the filter in `params`. */
	async count(params?: QueryParams): Promise<number> {
		const { filter } = this.parse(params);
		return this.files.countDocuments(filter as Document);
	}

	/** Download stream of the latest file matching the query, `undefined` when there is none. */
	async findOne(query: Filter<GridFSFile>) {
		const [file] = await this.bucketFS.find(query, sorted(LATEST_FIRST, { limit: 1 })).toArray();
		return file ? this.bucketFS.openDownloadStream(file._id) : undefined;
	}

	/** Download stream of the latest revision of the file named `fd`, `undefined` when there is none. */
	async findById(fd: string | number) {
		return this.findOne({ filename: String(fd) });
	}

	/** Name, content type, size and stored metadata of the latest revision of the file named `fd`; `undefined` when there is none. */
	async stat(fd: string | number) {
		const [file] = await this.bucketFS.find({ filename: String(fd) }, sorted(LATEST_FIRST, { limit: 1 })).toArray();
		if (!file) return undefined;
		const contentType = (file as { contentType?: string }).contentType ?? file.metadata?.contentType;
		return {
			filename: file.filename,
			contentType: typeof contentType === "string" ? contentType : undefined,
			size: file.length,
			metadata: file.metadata as Record<string, unknown> | undefined,
		};
	}

	/**
	 * Stores the stream as `meta.filename` (else `meta.id`, else a random UUID). An existing name gets a new
	 * revision: `metadata.version` is the previous one plus one. `meta` becomes the file's `metadata` (and is
	 * annotated with `version`). Resolves to the stored revision's details (`id` is its GridFS `_id`).
	 *
	 * `meta.expectedVersion` (string or number, never stored) fences the write: `"0"` requires that no revision of
	 * the name exists, `"N"` that the newest is N. A failed check, or losing the race for the next revision at the
	 * unique index, throws `VersionConflictError` and leaves no chunks behind.
	 */
	async save(entity: NodeJS.ReadableStream, meta: Document = {}): Promise<FileDetails> {
		if (!isReadable(entity)) throw new MoleculerError("Entity is not a stream", 400, "E_BAD_REQUEST");

		const filename = String(meta.filename || meta.id || randomUUID());
		const contentType = meta.contentType || mime.lookup(filename) || undefined;

		delete meta.$multipart;
		const { expectedVersion } = meta;
		delete meta.expectedVersion;

		const current = expectedVersion === undefined ? (await this.newest(filename)).version : await this.fence(filename, expectedVersion);
		meta.version = String(parseInt(current) + 1);

		const upload = this.bucketFS.openUploadStream(filename, { metadata: meta, contentType });
		try {
			await pipeline(entity, upload);
		} catch (err) {
			// Do not leave the chunks of a half-written file behind
			await upload.abort().catch(() => undefined);
			if (!isDuplicateKey(err)) throw err;
			// The files document was refused after the chunks were written
			await this.db.collection(`${this.bucketName}.chunks`).deleteMany({ files_id: upload.id });
			throw new VersionConflictError(filename, String(expectedVersion ?? current), (await this.newest(filename)).version);
		}
		return { id: upload.id.toHexString(), filename, contentType, size: upload.length, metadata: meta };
	}

	/**
	 * Saves the bytes of revision `version` of `filename` again as a new revision, with that revision's metadata
	 * merged with `meta` and `restoredFrom: version`. It goes through `save`, so numbering and `meta.expectedVersion`
	 * apply. Throws `FileNotFoundError` when the revision does not exist.
	 */
	async restore(filename: string, version: string | number, meta: Document = {}): Promise<FileDetails> {
		const [file] = await this.bucketFS.find({ filename, "metadata.version": String(version) }, { limit: 1 }).toArray();
		if (!file) throw new FileNotFoundError(`${filename}@${version}`);
		return this.save(this.bucketFS.openDownloadStream(file._id), { ...file.metadata, ...meta, filename, restoredFrom: String(version) });
	}

	/**
	 * Moves every revision of `filename` to `newFilename` in one update. Throws `FileNotFoundError` when
	 * `filename` has no revision, and `VersionConflictError` when `newFilename` already has one (reported as
	 * expected `"0"`) or when `expectedVersion` is not the newest revision of `filename`.
	 */
	async rename(filename: string, newFilename: string, { expectedVersion }: { expectedVersion?: string | number } = {}) {
		if (expectedVersion !== undefined) await this.fence(filename, expectedVersion);
		else if (!(await this.newest(filename)).latest) throw new FileNotFoundError(filename);
		const target = await this.newest(newFilename);
		if (target.latest) throw new VersionConflictError(newFilename, "0", target.version);
		try {
			await this.files.updateMany({ filename }, { $set: { filename: newFilename } });
		} catch (err) {
			if (isDuplicateKey(err)) throw new VersionConflictError(newFilename, "0", (await this.newest(newFilename)).version);
			throw err;
		}
		return { filename: newFilename };
	}

	/** New revision of the file `id` (moleculer-files passes the id; a metadata object is accepted too). */
	async updateById(entity: NodeJS.ReadableStream, id: string | number | Document) {
		const meta = typeof id === "object" && id !== null ? id : { filename: String(id) };
		return this.save(entity, meta);
	}

	/**
	 * Removes a file: by GridFS `_id` when `id` is one that exists, else every revision of the file named `id`.
	 * Resolves to `{ id }`, or `undefined` when nothing matched.
	 */
	async removeById(id: string | number | ObjectId) {
		if (id instanceof ObjectId || (typeof id === "string" && ObjectId.isValid(id))) {
			const _id = new ObjectId(id);
			const exists = await this.bucketFS.find({ _id }, { limit: 1 }).hasNext();
			if (exists) {
				await this.bucketFS.delete(_id);
				return { id: _id };
			}
		}
		const files = await this.bucketFS.find({ filename: String(id) }).toArray();
		if (files.length === 0) return undefined;
		for (const file of files) await this.bucketFS.delete(file._id);
		return { id };
	}

	/**
	 * Removes every revision of each file named in `filenames`, chunks included, in one pass over the `files` and
	 * `chunks` collections. Resolves to the filenames that existed; unknown ones are ignored.
	 */
	async removeMany(filenames: Array<string | number>): Promise<string[]> {
		const names = filenames.map(String);
		if (names.length === 0) return [];
		const files = await this.bucketFS.find({ filename: { $in: names } }).toArray();
		if (files.length === 0) return [];
		const ids = files.map((f) => f._id);
		// `files` first: a failure in between leaves orphan chunks, never a listed file without its data
		await this.files.deleteMany({ _id: { $in: ids } });
		await this.db.collection(`${this.bucketName}.chunks`).deleteMany({ files_id: { $in: ids } });
		return [...new Set(files.map((f) => f.filename))];
	}

	// TODO: Implement
	clear() {
		this.service.logger.info("`clear` is not currently implemented for GridFSAdapter.");
	}
}

export default GridFSAdapter;
