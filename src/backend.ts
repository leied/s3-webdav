import { S3Bucket, type S3Config } from './s3';
import type { StorageBucket } from './storage';

export interface BackendEnv {
	/** R2 bucket binding, used when no S3 endpoint is configured. */
	bucket?: R2Bucket;

	/** Setting S3_ENDPOINT switches the worker to the generic S3 backend. */
	S3_ENDPOINT?: string;
	S3_BUCKET?: string;
	S3_REGION?: string;
	S3_ACCESS_KEY_ID?: string;
	S3_SECRET_ACCESS_KEY?: string;
	S3_SESSION_TOKEN?: string;
	/** `path` (default) or `virtual`. */
	S3_URL_STYLE?: string;
	/** Upper bound on parallel S3 requests issued for a single WebDAV request (default 6). */
	S3_MAX_CONCURRENCY?: string;
	/** Retries for throttled (429/503) or failed S3 requests (default 4, 0 disables). */
	S3_MAX_RETRIES?: string;
}

export class ConfigurationError extends Error {
	constructor(message: string) {
		super(message);
		this.name = 'ConfigurationError';
	}
}

/** Workers allow 6 simultaneous outgoing connections per request; more just queue. */
const DEFAULT_MAX_CONCURRENCY = 6;
const DEFAULT_MAX_RETRIES = 4;

function inferRegion(endpoint: URL): string {
	let aws = endpoint.hostname.match(/(?:^|\.)s3[.-]([a-z0-9-]+)\.amazonaws\.com$/);
	if (aws && aws[1] !== 'external-1') {
		return aws[1];
	}
	if (endpoint.hostname.endsWith('.r2.cloudflarestorage.com')) {
		return 'auto';
	}
	return 'us-east-1';
}

function parseInteger(name: string, value: string | undefined, fallback: number, minimum: number): number {
	if (value === undefined || value.trim() === '') {
		return fallback;
	}
	let parsed = Number(value);
	if (!Number.isInteger(parsed) || parsed < minimum) {
		throw new ConfigurationError(`${name} must be an integer >= ${minimum}`);
	}
	return parsed;
}

export function readS3Config(env: BackendEnv): S3Config {
	let missing = (['S3_BUCKET', 'S3_ACCESS_KEY_ID', 'S3_SECRET_ACCESS_KEY'] as const).filter((name) => !env[name]);
	if (missing.length > 0) {
		throw new ConfigurationError(
			`S3_ENDPOINT is set but ${missing.join(', ')} ${missing.length > 1 ? 'are' : 'is'} missing`,
		);
	}
	let endpoint: URL;
	try {
		endpoint = new URL(env.S3_ENDPOINT!);
	} catch {
		throw new ConfigurationError('S3_ENDPOINT must be an absolute http(s) URL');
	}
	if (endpoint.protocol !== 'https:' && endpoint.protocol !== 'http:') {
		throw new ConfigurationError('S3_ENDPOINT must be an absolute http(s) URL');
	}
	let urlStyle = (env.S3_URL_STYLE ?? 'path').toLowerCase();
	if (urlStyle !== 'path' && urlStyle !== 'virtual') {
		throw new ConfigurationError('S3_URL_STYLE must be "path" or "virtual"');
	}

	return {
		endpoint: endpoint.toString(),
		bucket: env.S3_BUCKET!,
		region: env.S3_REGION || inferRegion(endpoint),
		accessKeyId: env.S3_ACCESS_KEY_ID!,
		secretAccessKey: env.S3_SECRET_ACCESS_KEY!,
		sessionToken: env.S3_SESSION_TOKEN || undefined,
		urlStyle,
		maxConcurrency: parseInteger('S3_MAX_CONCURRENCY', env.S3_MAX_CONCURRENCY, DEFAULT_MAX_CONCURRENCY, 1),
		maxRetries: parseInteger('S3_MAX_RETRIES', env.S3_MAX_RETRIES, DEFAULT_MAX_RETRIES, 0),
	};
}

let cached: { signature: string; bucket: StorageBucket } | null = null;

/** Pick the storage backend: generic S3 when S3_ENDPOINT is set, otherwise the R2 binding. */
export function createStorageBucket(env: BackendEnv): StorageBucket {
	if (env.S3_ENDPOINT) {
		let config = readS3Config(env);
		let signature = JSON.stringify(config);
		if (cached?.signature !== signature) {
			cached = { signature, bucket: new S3Bucket(config) };
		}
		return cached.bucket;
	}
	if (env.bucket) {
		return env.bucket;
	}
	throw new ConfigurationError('No storage configured: bind an R2 bucket as `bucket` or set S3_ENDPOINT');
}
