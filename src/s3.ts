import { AwsClient } from 'aws4fetch';
import { DOMParser } from '@xmldom/xmldom';
import { mapWithConcurrency } from './concurrency';
import {
	knownStreamLength,
	StorageError,
	type StorageBucket,
	type StorageGetOptions,
	type StorageListOptions,
	type StorageListResult,
	type StorageObject,
	type StorageObjectBody,
	type StoragePutOptions,
	type StoragePutValue,
} from './storage';

export interface S3Config {
	/** Base URL of the S3 API, e.g. `https://s3.us-east-1.amazonaws.com` or `http://127.0.0.1:9000`. */
	endpoint: string;
	bucket: string;
	region: string;
	accessKeyId: string;
	secretAccessKey: string;
	sessionToken?: string;
	/** `path` puts the bucket in the URL path, `virtual` in the hostname. */
	urlStyle: 'path' | 'virtual';
	/** Maximum number of concurrent HEAD requests used to enrich listings with metadata. */
	maxConcurrency: number;
	/** How many times a throttled or failed request is retried (default 4). */
	maxRetries: number;
}

/** Backoff for retries: full jitter over an exponentially growing window. */
const RETRY_BASE_DELAY_MS = 100;
const RETRY_MAX_DELAY_MS = 5_000;
/** A Retry-After longer than this is passed on to the client instead of waited out. */
const MAX_HONOURED_RETRY_AFTER_SECONDS = 10;
const RETRYABLE_STATUSES = new Set([429, 500, 502, 503, 504]);

function sleep(ms: number): Promise<void> {
	return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * All custom metadata is stored as URI-encoded JSON in a single header: S3
 * lowercases user metadata names and only accepts ASCII values, while the
 * WebDAV layer needs case-sensitive keys and arbitrary (XML) values.
 */
const CUSTOM_METADATA_HEADER = 'x-amz-meta-webdav';
const CONDITIONAL_GET_HEADERS = ['If-Match', 'If-None-Match', 'If-Modified-Since', 'If-Unmodified-Since'] as const;
const CONDITIONAL_PUT_HEADERS = ['If-Match', 'If-None-Match'] as const;
const DELETE_OBJECTS_BATCH_SIZE = 1000;

/**
 * Full-object bodies returned by `get()`, with the key and size they came
 * from. Handlers copy or rewrite objects as `put(dst, (await get(src)).body)`;
 * recognising those bodies lets `put()` use a server-side CopyObject instead
 * of streaming the data through the Worker.
 */
const bodySources = new WeakMap<ReadableStream, { key: string; size: number }>();

/** Single-request CopyObject is limited to 5 GiB. */
const MAX_COPY_OBJECT_SIZE = 5 * 1024 ** 3;
/** CopyObject can fail after a 200 status; these error codes are worth retrying. */
const RETRYABLE_ERROR_CODES = new Set(['SlowDown', 'InternalError', 'ServiceUnavailable', 'RequestTimeout']);

function encodeKey(key: string): string {
	return key
		.split('/')
		.map((segment) =>
			encodeURIComponent(segment).replace(/[!'()*]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`),
		)
		.join('/');
}

/**
 * Keys must map to exactly one object URL. An empty key addresses the bucket
 * itself (PUT would be CreateBucket), and URL parsing collapses "." and ".."
 * segments, so with path-style URLs "../other-bucket/key" would reach a
 * different bucket with the same credentials.
 */
function assertAddressableKey(key: string): void {
	if (key === '' || key.split('/').some((segment) => segment === '.' || segment === '..')) {
		throw new StorageError(400, `S3 key ${JSON.stringify(key)} cannot be addressed safely`);
	}
}

function escapeXml(value: string): string {
	return value
		.replaceAll('&', '&amp;')
		.replaceAll('<', '&lt;')
		.replaceAll('>', '&gt;')
		.replaceAll('"', '&quot;')
		.replaceAll("'", '&apos;');
}

function unquoteEtag(etag: string | null): string {
	return (etag ?? '').replace(/^W\//, '').replace(/^"|"$/g, '');
}

function parseDate(value: string | null | undefined): Date {
	let date = value ? new Date(value) : new Date(0);
	return Number.isNaN(date.getTime()) ? new Date(0) : date;
}

function encodeCustomMetadata(metadata: Record<string, string>): string {
	return encodeURIComponent(JSON.stringify(metadata));
}

function decodeCustomMetadata(value: string | null): Record<string, string> {
	if (value === null) {
		return {};
	}
	try {
		let parsed = JSON.parse(decodeURIComponent(value));
		if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
			return Object.fromEntries(Object.entries(parsed).filter(([, v]) => typeof v === 'string')) as Record<
				string,
				string
			>;
		}
	} catch {}
	return {};
}

function toHttpMetadata(metadata: R2HTTPMetadata | Headers | undefined): R2HTTPMetadata {
	if (metadata === undefined) {
		return {};
	}
	if (metadata instanceof Headers) {
		let expires = metadata.get('Expires');
		return {
			contentType: metadata.get('Content-Type') ?? undefined,
			contentLanguage: metadata.get('Content-Language') ?? undefined,
			contentDisposition: metadata.get('Content-Disposition') ?? undefined,
			contentEncoding: metadata.get('Content-Encoding') ?? undefined,
			cacheControl: metadata.get('Cache-Control') ?? undefined,
			cacheExpiry: expires ? parseDate(expires) : undefined,
		};
	}
	return metadata;
}

function httpMetadataHeaders(metadata: R2HTTPMetadata): Record<string, string> {
	let headers: Record<string, string> = {};
	if (metadata.contentType) headers['Content-Type'] = metadata.contentType;
	if (metadata.contentLanguage) headers['Content-Language'] = metadata.contentLanguage;
	if (metadata.contentDisposition) headers['Content-Disposition'] = metadata.contentDisposition;
	if (metadata.contentEncoding) headers['Content-Encoding'] = metadata.contentEncoding;
	if (metadata.cacheControl) headers['Cache-Control'] = metadata.cacheControl;
	if (metadata.cacheExpiry && metadata.cacheExpiry.getTime() > 0) {
		headers['Expires'] = metadata.cacheExpiry.toUTCString();
	}
	return headers;
}

function objectFromHeaders(key: string, headers: Headers): StorageObject {
	let expires = headers.get('Expires');
	return {
		key,
		size: Number(headers.get('Content-Length') ?? 0),
		etag: unquoteEtag(headers.get('ETag')),
		uploaded: parseDate(headers.get('Last-Modified')),
		httpMetadata: {
			contentType: headers.get('Content-Type') ?? undefined,
			contentLanguage: headers.get('Content-Language') ?? undefined,
			contentDisposition: headers.get('Content-Disposition') ?? undefined,
			contentEncoding: headers.get('Content-Encoding') ?? undefined,
			cacheControl: headers.get('Cache-Control') ?? undefined,
			cacheExpiry: expires ? parseDate(expires) : undefined,
		},
		customMetadata: decodeCustomMetadata(headers.get(CUSTOM_METADATA_HEADER)),
	};
}

/** Parse `Content-Range: bytes <start>-<end>/<total>` into an R2-style range. */
function parseContentRange(header: string | null): { offset: number; length: number } | undefined {
	let match = header?.match(/^bytes (\d+)-(\d+)\/(?:\d+|\*)$/);
	if (!match) {
		return undefined;
	}
	let start = Number(match[1]);
	let end = Number(match[2]);
	return { offset: start, length: end - start + 1 };
}

function childText(element: Element, tagName: string): string | undefined {
	for (let child = element.firstChild; child !== null; child = child.nextSibling) {
		if (child.nodeType === child.ELEMENT_NODE && (child as Element).localName === tagName) {
			return child.textContent ?? '';
		}
	}
	return undefined;
}

async function describeError(response: Response): Promise<string> {
	let body = await response.text().catch(() => '');
	let code = body.match(/<Code>([^<]*)<\/Code>/)?.[1];
	let message = body.match(/<Message>([^<]*)<\/Message>/)?.[1];
	return [response.status, code, message].filter(Boolean).join(' ');
}

function parseRetryAfter(value: string | null): number | undefined {
	if (value === null) {
		return undefined;
	}
	let seconds = Number(value);
	if (Number.isFinite(seconds) && seconds >= 0) {
		return seconds;
	}
	let date = Date.parse(value);
	return Number.isNaN(date) ? undefined : Math.max(0, Math.ceil((date - Date.now()) / 1000));
}

export class S3Bucket implements StorageBucket {
	private readonly client: AwsClient;
	private readonly baseUrl: URL;

	constructor(private readonly config: S3Config) {
		this.client = new AwsClient({
			accessKeyId: config.accessKeyId,
			secretAccessKey: config.secretAccessKey,
			sessionToken: config.sessionToken,
			service: 's3',
			region: config.region,
			// Retries are handled by `send()` so that they can honour Retry-After.
			retries: 0,
		});

		let endpoint = new URL(config.endpoint);
		let basePath = endpoint.pathname.replace(/\/+$/, '');
		if (config.urlStyle === 'virtual') {
			endpoint.hostname = `${config.bucket}.${endpoint.hostname}`;
			endpoint.pathname = basePath;
		} else {
			endpoint.pathname = `${basePath}/${encodeKey(config.bucket)}`;
		}
		endpoint.search = '';
		endpoint.hash = '';
		this.baseUrl = endpoint;
	}

	get maxConcurrency(): number {
		return this.config.maxConcurrency;
	}

	private objectUrl(key: string): URL {
		assertAddressableKey(key);
		let url = new URL(this.baseUrl);
		url.pathname = `${url.pathname}/${encodeKey(key)}`;
		return url;
	}

	private bucketUrl(): URL {
		let url = new URL(this.baseUrl);
		if (url.pathname === '') {
			url.pathname = '/';
		}
		return url;
	}

	/**
	 * Send a signed request, retrying throttling (429, 503 SlowDown) and
	 * transient 5xx/network failures with exponential backoff and full jitter,
	 * as S3 providers ask clients to do. Retry-After is honoured when present.
	 * Streamed bodies cannot be replayed, so those requests are sent once.
	 */
	protected async send(url: URL, init: RequestInit): Promise<Response> {
		let replayable = !(init.body instanceof ReadableStream);
		let maxRetries = replayable ? this.config.maxRetries : 0;
		for (let attempt = 0; ; attempt++) {
			let response: Response;
			try {
				response = await this.client.fetch(url.toString(), init);
			} catch (error) {
				if (attempt >= maxRetries) {
					throw error;
				}
				await sleep(Math.random() * Math.min(RETRY_MAX_DELAY_MS, RETRY_BASE_DELAY_MS * 2 ** attempt));
				continue;
			}
			if (!RETRYABLE_STATUSES.has(response.status) || attempt >= maxRetries) {
				return response;
			}
			let retryAfter = parseRetryAfter(response.headers.get('Retry-After'));
			if (retryAfter !== undefined && retryAfter > MAX_HONOURED_RETRY_AFTER_SECONDS) {
				return response;
			}
			await response.body?.cancel();
			let backoff = Math.random() * Math.min(RETRY_MAX_DELAY_MS, RETRY_BASE_DELAY_MS * 2 ** attempt);
			await sleep(Math.max(backoff, (retryAfter ?? 0) * 1000));
		}
	}

	private async fail(operation: string, key: string, response: Response): Promise<never> {
		let detail = await describeError(response);
		if (response.status === 429 || response.status === 503) {
			throw new StorageError(
				503,
				`S3 ${operation} ${key} throttled: ${detail}`,
				parseRetryAfter(response.headers.get('Retry-After')),
			);
		}
		throw new StorageError(502, `S3 ${operation} ${key} failed: ${detail}`);
	}

	async head(key: string): Promise<StorageObject | null> {
		// The bucket root is never an object; HEAD on it would be a HeadBucket call.
		if (key === '') {
			return null;
		}
		let response = await this.send(this.objectUrl(key), { method: 'HEAD' });
		if (response.status === 404) {
			return null;
		}
		if (!response.ok) {
			return this.fail('HEAD', key, response);
		}
		return objectFromHeaders(key, response.headers);
	}

	get(key: string, options: StorageGetOptions & { onlyIf: Headers }): Promise<StorageObjectBody | StorageObject | null>;
	get(key: string, options?: Omit<StorageGetOptions, 'onlyIf'>): Promise<StorageObjectBody | null>;
	async get(key: string, options: StorageGetOptions = {}): Promise<StorageObjectBody | StorageObject | null> {
		if (key === '') {
			return null;
		}
		let headers = new Headers();
		for (const name of CONDITIONAL_GET_HEADERS) {
			let value = options.onlyIf?.get(name);
			if (value) {
				headers.set(name, value);
			}
		}
		let range = options.range?.get('Range');
		if (range) {
			headers.set('Range', range);
		}

		let response = await this.send(this.objectUrl(key), { method: 'GET', headers });
		if (response.status === 404) {
			await response.body?.cancel();
			return null;
		}
		if (response.status === 304 || response.status === 412) {
			await response.body?.cancel();
			// A failed precondition is signalled, as in R2, by an object without a body.
			return {
				key,
				size: 0,
				etag: unquoteEtag(response.headers.get('ETag')),
				uploaded: parseDate(response.headers.get('Last-Modified')),
			};
		}
		if (response.status === 416) {
			await response.body?.cancel();
			throw new StorageError(416, `S3 GET ${key}: range not satisfiable`);
		}
		if (!response.ok || response.body === null) {
			return this.fail('GET', key, response);
		}

		let object = objectFromHeaders(key, response.headers);
		let body = response.body;
		if (response.status === 206) {
			object.range = parseContentRange(response.headers.get('Content-Range'));
			let total = response.headers.get('Content-Range')?.match(/\/(\d+)$/)?.[1];
			object.size = total === undefined ? object.size : Number(total);
		} else {
			bodySources.set(body, { key, size: object.size });
		}
		return { ...object, body };
	}

	async put(key: string, value: StoragePutValue, options: StoragePutOptions = {}): Promise<StorageObject | null> {
		let httpMetadata = toHttpMetadata(options.httpMetadata);
		let headers = new Headers(httpMetadataHeaders(httpMetadata));
		headers.set(CUSTOM_METADATA_HEADER, encodeCustomMetadata(options.customMetadata ?? {}));
		for (const name of CONDITIONAL_PUT_HEADERS) {
			let conditionValue = options.onlyIf?.get(name);
			if (conditionValue) {
				headers.set(name, conditionValue);
			}
		}

		let body: BodyInit;
		let size: number;
		if (value === null) {
			body = new Uint8Array();
			size = 0;
		} else if (value instanceof ReadableStream) {
			let source = bodySources.get(value);
			if (source !== undefined && source.size <= MAX_COPY_OBJECT_SIZE && options.onlyIf === undefined) {
				await value.cancel();
				return this.copy(source, key, httpMetadata, options.customMetadata ?? {});
			}
			let declaredLength = knownStreamLength(value);
			if (source !== undefined) {
				// S3 rejects chunked uploads, so give the stream a fixed Content-Length.
				body = value.pipeThrough(new FixedLengthStream(source.size));
				size = source.size;
			} else if (declaredLength !== undefined) {
				body = value;
				size = declaredLength;
			} else {
				let buffer = await new Response(value).arrayBuffer();
				body = buffer;
				size = buffer.byteLength;
			}
		} else if (typeof value === 'string') {
			let encoded = new TextEncoder().encode(value);
			body = encoded;
			size = encoded.byteLength;
		} else {
			body = value;
			size = value.byteLength;
		}
		headers.set('Content-Length', size.toString());

		let response = await this.send(this.objectUrl(key), { method: 'PUT', headers, body });
		if (response.status === 412) {
			await response.body?.cancel();
			return null;
		}
		if (!response.ok) {
			return this.fail('PUT', key, response);
		}
		await response.body?.cancel();
		return {
			key,
			size,
			etag: unquoteEtag(response.headers.get('ETag')),
			uploaded: new Date(),
			httpMetadata,
			customMetadata: options.customMetadata ?? {},
		};
	}

	/** Server-side copy that replaces the destination's metadata (also used to rewrite metadata in place). */
	private async copy(
		source: { key: string; size: number },
		key: string,
		httpMetadata: R2HTTPMetadata,
		customMetadata: Record<string, string>,
	): Promise<StorageObject> {
		let headers = new Headers(httpMetadataHeaders(httpMetadata));
		headers.set(CUSTOM_METADATA_HEADER, encodeCustomMetadata(customMetadata));
		assertAddressableKey(source.key);
		headers.set('x-amz-copy-source', `/${encodeKey(this.config.bucket)}/${encodeKey(source.key)}`);
		headers.set('x-amz-metadata-directive', 'REPLACE');

		for (let attempt = 0; ; attempt++) {
			let response = await this.send(this.objectUrl(key), { method: 'PUT', headers });
			if (!response.ok) {
				return this.fail('CopyObject', key, response);
			}
			// CopyObject may report an error inside a 200 response.
			let result = await response.text();
			let code = result.match(/<Error>[\s\S]*?<Code>([^<]*)<\/Code>/)?.[1];
			if (code === undefined) {
				return {
					key,
					size: source.size,
					etag: unquoteEtag(result.match(/<ETag>([^<]*)<\/ETag>/)?.[1]?.replaceAll('&quot;', '"') ?? null),
					uploaded: new Date(),
					httpMetadata,
					customMetadata,
				};
			}
			if (!RETRYABLE_ERROR_CODES.has(code) || attempt >= this.config.maxRetries) {
				throw new StorageError(RETRYABLE_ERROR_CODES.has(code) ? 503 : 502, `S3 CopyObject ${key} failed: ${code}`);
			}
			await sleep(Math.random() * Math.min(RETRY_MAX_DELAY_MS, RETRY_BASE_DELAY_MS * 2 ** attempt));
		}
	}

	async delete(keys: string | string[]): Promise<void> {
		let keyList = (Array.isArray(keys) ? keys : [keys]).filter((key) => key !== '');
		if (keyList.length === 1) {
			let response = await this.send(this.objectUrl(keyList[0]), { method: 'DELETE' });
			if (!response.ok && response.status !== 404) {
				return this.fail('DELETE', keyList[0], response);
			}
			await response.body?.cancel();
			return;
		}
		for (let start = 0; start < keyList.length; start += DELETE_OBJECTS_BATCH_SIZE) {
			await this.deleteBatch(keyList.slice(start, start + DELETE_OBJECTS_BATCH_SIZE));
		}
	}

	private async deleteBatch(keys: string[]): Promise<void> {
		let body = `<?xml version="1.0" encoding="UTF-8"?><Delete><Quiet>true</Quiet>${keys
			.map((key) => `<Object><Key>${escapeXml(key)}</Key></Object>`)
			.join('')}</Delete>`;
		let bytes = new TextEncoder().encode(body);
		let md5 = await crypto.subtle.digest('MD5', bytes);
		let url = this.bucketUrl();
		url.searchParams.set('delete', '');
		let response = await this.send(url, {
			method: 'POST',
			headers: {
				'Content-Type': 'application/xml',
				'Content-MD5': btoa(String.fromCharCode(...new Uint8Array(md5))),
			},
			body: bytes,
		});

		if (response.status === 501 || response.status === 405) {
			// Some S3-compatible services lack DeleteObjects; fall back to single deletes.
			await response.body?.cancel();
			await mapWithConcurrency(keys, this.config.maxConcurrency, (key) => this.delete(key));
			return;
		}
		if (!response.ok) {
			return this.fail('DeleteObjects', keys[0], response);
		}
		let result = await response.text();
		let error = result.match(/<Error>[\s\S]*?<Key>([^<]*)<\/Key>[\s\S]*?<Code>([^<]*)<\/Code>/);
		if (error) {
			throw new StorageError(502, `S3 DeleteObjects ${error[1]} failed: ${error[2]}`);
		}
	}

	async list(options: StorageListOptions = {}): Promise<StorageListResult> {
		let url = this.bucketUrl();
		url.searchParams.set('list-type', '2');
		if (options.prefix) url.searchParams.set('prefix', options.prefix);
		if (options.delimiter) url.searchParams.set('delimiter', options.delimiter);
		if (options.cursor) url.searchParams.set('continuation-token', options.cursor);
		if (options.limit) url.searchParams.set('max-keys', options.limit.toString());

		let response = await this.send(url, { method: 'GET' });
		if (!response.ok) {
			return this.fail('ListObjectsV2', options.prefix ?? '', response);
		}
		let document = new DOMParser().parseFromString(await response.text(), 'application/xml');
		let root = document.documentElement;
		let objects: StorageObject[] = [];
		let contents = root.getElementsByTagName('Contents');
		for (let index = 0; index < contents.length; index++) {
			let element = contents[index];
			let key = childText(element, 'Key');
			if (key === undefined) {
				continue;
			}
			objects.push({
				key,
				size: Number(childText(element, 'Size') ?? 0),
				etag: unquoteEtag(childText(element, 'ETag') ?? null),
				uploaded: parseDate(childText(element, 'LastModified')),
			});
		}

		if (options.include && options.include.length > 0) {
			// ListObjectsV2 does not return metadata, so fetch it per object.
			objects = (
				await mapWithConcurrency(objects, this.config.maxConcurrency, async (object) => this.head(object.key))
			).filter((object): object is StorageObject => object !== null);
		}

		let truncated = childText(root, 'IsTruncated') === 'true';
		let cursor = childText(root, 'NextContinuationToken');
		return truncated && cursor ? { objects, truncated: true, cursor } : { objects, truncated: false };
	}
}
