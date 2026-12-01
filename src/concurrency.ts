/**
 * Run `task` over `items` with at most `limit` tasks in flight at once.
 *
 * Results keep the order of `items`. The first rejection is rethrown after
 * in-flight tasks settle, and no new tasks are started once one has failed.
 */
export async function mapWithConcurrency<T, R>(
	items: Iterable<T> | AsyncIterable<T>,
	limit: number,
	task: (item: T, index: number) => Promise<R>,
): Promise<R[]> {
	let results: R[] = [];
	let running = new Set<Promise<void>>();
	let failure: { error: unknown } | null = null;
	let index = 0;

	for await (const item of items as AsyncIterable<T>) {
		if (failure !== null) {
			break;
		}
		let current = index++;
		let promise: Promise<void> = task(item, current).then(
			(result) => {
				results[current] = result;
			},
			(error) => {
				failure ??= { error };
			},
		);
		let tracked = promise.finally(() => running.delete(tracked));
		running.add(tracked);
		if (running.size >= Math.max(1, limit)) {
			await Promise.race(running);
		}
	}

	await Promise.all(running);
	if (failure !== null) {
		throw (failure as { error: unknown }).error;
	}
	return results;
}
