/**
 * The subset of the R2 bucket API that the WebDAV handlers rely on.
 *
 * `R2Bucket` satisfies this interface directly, and `S3Bucket` (see ./s3.ts)
 * implements it on top of any S3-compatible endpoint.
 */

export interface StorageObject {
	key: string;
	size: number;
	/** Unquoted entity tag, matching `R2Object.etag`. */
	etag: string;
	uploaded: Date;
	httpMetadata?: R2HTTPMetadata;
	customMetadata?: Record<string, string>;
	range?: R2Range;
}

export interface StorageObjectBody extends StorageObject {
	body: ReadableStream;
}

export interface StorageGetOptions {
	onlyIf?: Headers;
	range?: Headers;
}

export interface StoragePutOptions {
	onlyIf?: Headers;
	httpMetadata?: R2HTTPMetadata | Headers;
	customMetadata?: Record<string, string>;
}

export interface StorageListOptions {
	prefix?: string;
	delimiter?: string;
	cursor?: string;
	limit?: number;
	include?: ('httpMetadata' | 'customMetadata')[];
}

export interface StorageListResult {
	objects: StorageObject[];
	truncated: boolean;
	cursor?: string;
}

export type StoragePutValue = ReadableStream | ArrayBuffer | ArrayBufferView | string | null;

export interface StorageBucket {
	/** Preferred upper bound on parallel operations issued for one WebDAV request. */
	readonly maxConcurrency?: number;
	head(key: string): Promise<StorageObject | null>;
	/**
	 * Resolves to an object with a body on success, an object without a body
	 * when an `onlyIf` precondition fails, and `null` when the key is missing.
	 */
	get(key: string, options: StorageGetOptions & { onlyIf: Headers }): Promise<StorageObjectBody | StorageObject | null>;
	get(key: string, options?: Omit<StorageGetOptions, 'onlyIf'>): Promise<StorageObjectBody | null>;
	/** Resolves to `null` when an `onlyIf` precondition fails. */
	put(key: string, value: StoragePutValue, options?: StoragePutOptions): Promise<StorageObject | null>;
	delete(keys: string | string[]): Promise<void>;
	list(options?: StorageListOptions): Promise<StorageListResult>;
}

const knownStreamLengths = new WeakMap<ReadableStream, number>();

/**
 * Wrap `stream` so it carries an exact length. R2 accepts such streams
 * directly; the S3 backend uses the length as Content-Length instead of
 * buffering the body.
 */
export function withKnownLength(stream: ReadableStream, length: number): ReadableStream {
	let fixed = stream.pipeThrough(new FixedLengthStream(length));
	knownStreamLengths.set(fixed, length);
	return fixed;
}

export function knownStreamLength(stream: ReadableStream): number | undefined {
	return knownStreamLengths.get(stream);
}

/** Thrown by storage backends for failures that map onto a specific HTTP status. */
export class StorageError extends Error {
	constructor(
		readonly status: number,
		message: string,
		readonly retryAfterSeconds?: number,
	) {
		super(message);
		this.name = 'StorageError';
	}
}
