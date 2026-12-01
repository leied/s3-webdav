# r2-webdav

[![Deploy to Cloudflare Workers](https://deploy.workers.cloudflare.com/button)](https://deploy.workers.cloudflare.com/?url=https://github.com/abersheeran/r2-webdav)

Use Cloudflare Workers to provide a WebDav interface for Cloudflare R2 or any S3-compatible storage.

Currently the server advertises WebDAV Class 1 and Class 2 (LOCK/UNLOCK) support.

## Usage

The worker stores files either in an R2 bucket bound to the worker, or in any S3-compatible bucket reached over its API endpoint (AWS S3, MinIO, Backblaze B2, Wasabi, R2's S3 API, ...).

### R2 binding

Change wrangler.toml to your own.

```toml
[[r2_buckets]]
binding = 'bucket' # <~ valid JavaScript variable name, don't change this
bucket_name = 'webdav'
```

Then use wrangler to deploy.

```bash
wrangler deploy

wrangler secret put USERNAME
wrangler secret put PASSWORD
```

`USERNAME` and `PASSWORD` are required: until both are set, the worker answers every request with `500` instead of serving files.

### Generic S3 with a custom endpoint

Setting `S3_ENDPOINT` switches the worker to the S3 backend; the R2 binding is then ignored and can be removed.

| Variable               | Required | Description                                                                                              |
| ---------------------- | -------- | -------------------------------------------------------------------------------------------------------- |
| `S3_ENDPOINT`          | yes      | API base URL, e.g. `https://s3.eu-west-1.amazonaws.com`, `https://<account>.r2.cloudflarestorage.com`    |
| `S3_BUCKET`            | yes      | Bucket name                                                                                              |
| `S3_ACCESS_KEY_ID`     | yes      | Access key (store as a secret)                                                                           |
| `S3_SECRET_ACCESS_KEY` | yes      | Secret key (store as a secret)                                                                           |
| `S3_SESSION_TOKEN`     | no       | Session token for temporary credentials                                                                  |
| `S3_REGION`            | no       | Signing region. Inferred for AWS (`s3.<region>.amazonaws.com`) and R2 (`auto`), otherwise `us-east-1`    |
| `S3_URL_STYLE`         | no       | `path` (default, `https://endpoint/bucket/key`) or `virtual` (`https://bucket.endpoint/key`)             |
| `S3_MAX_CONCURRENCY`   | no       | Max parallel S3 requests per WebDAV request (default `6`, the Workers simultaneous-connection limit)     |
| `S3_MAX_RETRIES`       | no       | Retries for throttled (`429`, `503 SlowDown`) or failed requests, with exponential backoff (default `4`) |

```toml
[vars]
S3_ENDPOINT = "https://s3.eu-west-1.amazonaws.com"
S3_BUCKET = "webdav"
```

```bash
wrangler secret put S3_ACCESS_KEY_ID
wrangler secret put S3_SECRET_ACCESS_KEY
```

Things to know about the S3 backend:

- Every S3 call is a [subrequest](https://developers.cloudflare.com/workers/platform/limits/#subrequests). S3 listings carry no metadata, so a `PROPFIND` costs one `HEAD` per entry; on the Workers Free plan (50 subrequests per request) folders with more than about 45 entries cannot be listed. Use Workers Paid or the R2 binding for larger folders.
- WebDAV metadata (collection markers, locks, dead properties) is stored as JSON in the `x-amz-meta-webdav` header. AWS caps user metadata at 2 KB per object, which limits how many custom properties a file can hold.
- Copies, moves and property/lock updates use server-side `CopyObject`, so data does not stream through the worker (objects up to 5 GiB).

### Rate limiting

wrangler.toml binds a [rate limiter](https://developers.cloudflare.com/workers/runtime-apis/bindings/rate-limit/) as `RATE_LIMITER`, keyed per client IP, with a budget of 1000 per 60 seconds. Each request costs 1, and a request with wrong credentials costs `RATE_LIMIT_FAILED_AUTH_COST` (default 50), which allows about 20 password guesses per minute. Once the budget is spent the client gets `429 Too Many Requests` with `Retry-After`, even with valid credentials, so a locked-out client cannot tell whether a guess was right. Counts are kept per Cloudflare location. Tune `limit`/`period` in wrangler.toml, or remove the block to disable it.

Requests to storage are also limited: collection `COPY`/`MOVE` run at most 6 operations at a time, and the S3 backend backs off and retries when the provider throttles it.

### File versioning (backups)

Like Backblaze B2's file versions, overwritten and deleted files are not lost right away. Before a file is overwritten (`PUT`, or `COPY`/`MOVE` onto it) or deleted (including inside a deleted folder), the worker copies it to `/.versions/<path>/<name>~<timestamp><ext>`, for example `/.versions/docs/report~2026-12-01T20.40.00.123Z.pdf`. If that copy fails, the delete or overwrite does not happen.

- **Restore** a file by copying a version back, e.g. drag it out of `.versions` in your file manager, or `COPY /.versions/docs/report~….pdf` with `Destination: /docs/report.pdf` (the current file is archived first).
- **Read-only history**: `/.versions` cannot be written, deleted, moved, locked or copied into over WebDAV, so a stolen password or a compromised client cannot erase it.
- **Retention**: a daily cron trigger (`[triggers]` in wrangler.toml) deletes versions older than `VERSION_RETENTION_DAYS` (default `30`). Set it to `0` to disable versioning; existing versions are then left alone.
- **Cost**: every overwrite or delete also writes a copy, and versions use storage until they expire. On the S3 backend, deleting a folder costs extra requests per file, which counts against the Workers subrequest limit.
- **Not an off-site backup**: versions live in the same bucket. They protect against mistakes and malicious clients, not against losing the bucket or the storage account. For that, also enable your provider's own protection (S3/B2 bucket versioning or Object Lock) or replicate the bucket elsewhere.

### Security notes

- Files are served with `Content-Security-Policy: sandbox` and `X-Content-Type-Options: nosniff`, so an uploaded HTML or SVG file cannot run scripts with your cached credentials. PDFs are exempt so browsers can still display them.
- The root collection cannot be deleted, created or overwritten (`DELETE /` returns `403`).
- WebDAV XML request bodies are limited to 1 MiB. Uploads over 8 MiB with a `Content-Length` are streamed rather than buffered.

## Development

With `wrangler`, you can run and deploy your Worker with the following commands:

```sh
# run your Worker in an ideal development workflow (with a local server, file watcher & more)
$ npm run dev

# deploy your Worker globally to the Cloudflare network (update your wrangler.toml file for configuration)
$ npm run deploy
```

## Test

Use [litmus](https://github.com/notroj/litmus) to test.

GitHub Actions runs the `basic`, `copymove`, `props`, and `locks` litmus suites against `wrangler dev --local`, once with the R2 binding and once with the S3 backend pointed at a [moto](https://github.com/getmoto/moto) S3 server.
The `http` suite is currently excluded because local Workers runs still time out on the interim `Expect: 100-continue` response check.
