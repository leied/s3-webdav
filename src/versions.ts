/**
 * Backblaze-B2-style file versioning.
 *
 * Before a file is overwritten or deleted, its current content is copied to
 * `/.versions/<path>/<name>~<timestamp><ext>`. The `.versions` tree is
 * read-only over WebDAV, so a compromised client cannot erase history; a
 * file is restored by COPYing a version back. A scheduled job deletes
 * versions older than VERSION_RETENTION_DAYS (like a B2 lifecycle rule).
 */

import { mapWithConcurrency } from './concurrency';
import type { StorageBucket, StorageObject } from './storage';

export const VERSIONS_ROOT = '.versions';

const COLLECTION_MARKER = '<collection />';
const DEFAULT_RETENTION_DAYS = 30;
const DEFAULT_CONCURRENCY = 6;
const DELETE_BATCH_SIZE = 1000;

/** `report~2026-12-01T20.40.00.123Z.pdf`: the timestamp goes before the extension so versions still open in the right app. */
const VERSION_NAME_PATTERN = /~\d{4}-\d{2}-\d{2}T\d{2}\.\d{2}\.\d{2}\.\d{3}Z(?:\.[^./]*)?$/;

export interface VersioningEnv {
	/** Days to keep previous versions (default 30). 0 disables versioning. */
	VERSION_RETENTION_DAYS?: string;
}

export function retentionDays(env: VersioningEnv): number {
	let raw = env.VERSION_RETENTION_DAYS;
	if (raw === undefined || raw.trim() === '') {
		return DEFAULT_RETENTION_DAYS;
	}
	let days = Number(raw);
	if (!Number.isFinite(days) || days < 0) {
		console.error(`Ignoring invalid VERSION_RETENTION_DAYS=${raw}; using ${DEFAULT_RETENTION_DAYS}`);
		return DEFAULT_RETENTION_DAYS;
	}
	return days;
}

export function isVersionsPath(path: string): boolean {
	return path === VERSIONS_ROOT || path.startsWith(`${VERSIONS_ROOT}/`);
}

export function versionKey(key: string, archivedAt: Date): string {
	let slash = key.lastIndexOf('/');
	let directory = key.slice(0, slash + 1);
	let name = key.slice(slash + 1);
	let dot = name.lastIndexOf('.');
	let [base, extension] = dot > 0 ? [name.slice(0, dot), name.slice(dot)] : [name, ''];
	// Colons are not allowed in Windows file names.
	let stamp = archivedAt.toISOString().replaceAll(':', '.');
	return `${VERSIONS_ROOT}/${directory}${base}~${stamp}${extension}`;
}

function isCollection(object: StorageObject): boolean {
	return object.customMetadata?.resourcetype === COLLECTION_MARKER;
}

/** Lock state belongs to the live resource, not to its history. */
function withoutLocks(metadata: Record<string, string> | undefined): Record<string, string> {
	return Object.fromEntries(Object.entries(metadata ?? {}).filter(([key]) => !key.startsWith('lock_')));
}

/** Archives files about to be destroyed by one WebDAV request. */
export class Versioner {
	private readonly ensuredCollections = new Set<string>();

	constructor(
		private readonly bucket: StorageBucket,
		readonly enabled: boolean,
	) {}

	/** Archive `key` if it is an existing file. Throws if the copy fails, so callers fail closed. */
	async archive(key: string): Promise<void> {
		if (!this.enabled || key === '' || isVersionsPath(key)) {
			return;
		}
		let object = await this.bucket.head(key);
		if (object === null || isCollection(object)) {
			return;
		}
		await this.archiveObject(object);
	}

	/** Archive `path` and, if it is a collection, every file below it. */
	async archiveTree(path: string): Promise<void> {
		if (!this.enabled || isVersionsPath(path)) {
			return;
		}
		let resource = path === '' ? null : await this.bucket.head(path);
		if (resource !== null && !isCollection(resource)) {
			await this.archiveObject(resource);
			return;
		}
		let prefix = path === '' ? '' : `${path}/`;
		let bucket = this.bucket;
		async function* descendants() {
			let cursor: string | undefined;
			do {
				let page = await bucket.list({ prefix, cursor, include: ['httpMetadata', 'customMetadata'] });
				yield* page.objects;
				cursor = page.truncated ? page.cursor : undefined;
			} while (cursor !== undefined);
		}
		await mapWithConcurrency(descendants(), this.bucket.maxConcurrency ?? DEFAULT_CONCURRENCY, async (object) => {
			if (!isCollection(object) && !isVersionsPath(object.key)) {
				await this.archiveObject(object);
			}
		});
	}

	private async archiveObject(object: StorageObject): Promise<void> {
		let source = await this.bucket.get(object.key);
		if (source === null) {
			return;
		}
		let target = versionKey(object.key, new Date());
		await this.ensureCollections(target.slice(0, target.lastIndexOf('/')));
		await this.bucket.put(target, source.body, {
			httpMetadata: source.httpMetadata,
			customMetadata: withoutLocks(source.customMetadata),
		});
	}

	/** Create collection markers for `path` and its ancestors so the history is browsable. */
	private async ensureCollections(path: string): Promise<void> {
		let segments = path.split('/');
		for (let depth = 1; depth <= segments.length; depth++) {
			let collection = segments.slice(0, depth).join('/');
			if (this.ensuredCollections.has(collection)) {
				continue;
			}
			let existing = await this.bucket.head(collection);
			if (existing === null) {
				await this.bucket.put(collection, new Uint8Array(), {
					customMetadata: { resourcetype: COLLECTION_MARKER },
				});
			}
			this.ensuredCollections.add(collection);
		}
	}
}

export interface PruneResult {
	deletedVersions: number;
	deletedCollections: number;
	keptVersions: number;
}

/**
 * Delete versions archived more than `days` ago, then collection markers
 * under `.versions` that no longer contain any version.
 */
export async function pruneVersions(bucket: StorageBucket, days: number, now: Date = new Date()): Promise<PruneResult> {
	let result: PruneResult = { deletedVersions: 0, deletedCollections: 0, keptVersions: 0 };
	if (days <= 0) {
		return result;
	}
	let cutoff = now.getTime() - days * 24 * 60 * 60 * 1000;
	let expired: string[] = [];
	let markers: string[] = [];
	let liveCollections = new Set<string>();

	let flush = async () => {
		if (expired.length > 0) {
			await bucket.delete(expired);
			result.deletedVersions += expired.length;
			expired = [];
		}
	};

	let cursor: string | undefined;
	do {
		let page = await bucket.list({ prefix: `${VERSIONS_ROOT}/`, cursor });
		for (const object of page.objects) {
			if (!VERSION_NAME_PATTERN.test(object.key)) {
				// Not a version: a collection marker created by Versioner.
				markers.push(object.key);
			} else if (object.uploaded.getTime() < cutoff) {
				expired.push(object.key);
				if (expired.length >= DELETE_BATCH_SIZE) {
					await flush();
				}
			} else {
				result.keptVersions++;
				let segments = object.key.split('/');
				for (let depth = 1; depth < segments.length; depth++) {
					liveCollections.add(segments.slice(0, depth).join('/'));
				}
			}
		}
		cursor = page.truncated ? page.cursor : undefined;
	} while (cursor !== undefined);
	await flush();

	let emptyMarkers = markers.filter((marker) => !liveCollections.has(marker));
	for (let start = 0; start < emptyMarkers.length; start += DELETE_BATCH_SIZE) {
		let batch = emptyMarkers.slice(start, start + DELETE_BATCH_SIZE);
		await bucket.delete(batch);
		result.deletedCollections += batch.length;
	}
	return result;
}
