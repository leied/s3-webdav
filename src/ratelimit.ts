/**
 * The rate limiting binding, including the documented `delta` option
 * (https://developers.cloudflare.com/workers/runtime-apis/bindings/rate-limit/)
 * that @cloudflare/workers-types does not declare yet.
 */
export interface WeightedRateLimit {
	limit(options: { key: string; delta?: number }): Promise<RateLimitOutcome>;
}

export interface RateLimitEnv {
	/**
	 * Workers Rate Limiting binding (`[[ratelimits]]` in wrangler.toml), keyed
	 * per client IP. Requests are not limited when it is not bound.
	 */
	RATE_LIMITER?: WeightedRateLimit;
	/** Budget charged for a request with wrong credentials (default 50). */
	RATE_LIMIT_FAILED_AUTH_COST?: string;
}

export type AuthOutcome = 'authorized' | 'anonymous' | 'failed';

const DEFAULT_FAILED_AUTH_COST = 50;
/**
 * The binding does not report when its window resets; 60s is the longest
 * period it supports, so it is always a safe upper bound.
 */
const RETRY_AFTER_SECONDS = 60;

function failedAuthCost(env: RateLimitEnv): number {
	let cost = Number(env.RATE_LIMIT_FAILED_AUTH_COST ?? DEFAULT_FAILED_AUTH_COST);
	return Number.isInteger(cost) && cost >= 1 ? cost : DEFAULT_FAILED_AUTH_COST;
}

/**
 * Charge the request against its client's budget and return a 429 response
 * when the budget is exhausted.
 *
 * Every request costs 1, except requests with wrong credentials, which cost
 * RATE_LIMIT_FAILED_AUTH_COST. That caps password guessing at
 * limit / cost attempts per period while leaving normal traffic alone.
 *
 * The verdict is applied after the credentials were checked, regardless of
 * whether they were valid, so a locked-out client cannot use the difference
 * between 429 and 200 to learn that a guess was right.
 *
 * Counting happens per Cloudflare location and is eventually consistent, as
 * documented for the binding. It bounds abuse; it is not an exact quota.
 */
export async function enforceRateLimit(
	request: Request,
	env: RateLimitEnv,
	outcome: AuthOutcome,
): Promise<Response | null> {
	let limiter = env.RATE_LIMITER;
	if (limiter === undefined) {
		return null;
	}

	let clientIp = request.headers.get('CF-Connecting-IP') ?? 'unknown';
	let delta = outcome === 'failed' ? failedAuthCost(env) : 1;
	try {
		let { success } = await limiter.limit({ key: `ip:${clientIp}`, delta });
		if (success) {
			return null;
		}
	} catch (error) {
		// Fail open: an unavailable limiter must not take the server down.
		console.error('Rate limiter unavailable', error);
		return null;
	}

	return new Response('Too Many Requests', {
		status: 429,
		headers: { 'Retry-After': RETRY_AFTER_SECONDS.toString() },
	});
}
