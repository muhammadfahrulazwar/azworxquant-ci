# Third-party notices and scope

The original AzworxQuant code and synthetic fixtures have no new project-wide license. Repository visibility does not extend permission to redistribute that work. Third-party components remain under their applicable terms.

## Notice included

TradingView Lightweight Charts™ · Copyright © TradingView, Inc. The snapshot preserves in-application attribution and includes the [upstream Apache-2.0 license](third_party/Lightweight-Charts.LICENSE). The chart code is fetched for testing from the upstream 5.3.0 distribution and verified against a pinned SHA-256 digest. The chart bundle is excluded from the archive.

## Dependencies fetched by CI

| Scope | Components and license metadata | Treatment |
| --- | --- | --- |
| Runtime/stdlib | CPython (PSF license family) and SQLite (public domain per upstream) | Runner installations |
| Terminal | FastAPI, Pydantic, pydantic-core, annotated-doc, annotated-types, anyio, h11, typing-inspection (MIT); Click, idna, Starlette, Uvicorn (BSD-3-Clause); typing-extensions (PSF-2.0); OpenTelemetry API (Apache-2.0); Windows tzdata (Apache-2.0 wheel metadata) | Hash-pinned external wheels |
| Analytics and intelligence | DuckDB and Polars runtime (MIT); websockets, networkx and psutil (BSD-3-Clause) | Hash-pinned external wheels |
| Browser | Playwright (Apache-2.0), pyee (MIT), greenlet (MIT AND PSF-2.0) | Hash-pinned external wheels. Chromium and Edge ship with separate upstream notices. |

CI does not redistribute installed wheels, browser executables or archives. Preserve upstream attribution and applicable terms if a different distribution is proposed. No dependency audit in this snapshot gives permission to repackage a native binary.

## Excluded from this snapshot

Optional macro and forecast lockfiles, engine wheels, model artifacts and independently downloaded datasets are outside the snapshot. The RC10 reference digest and comparison source are included solely to verify the fail-closed admission test. Neither workflow installs or admits that engine. The audited synthetic reference parity cases require no native engine candidate. Official market archives, BLS captures, provider responses, test screenshots, private research evidence, and history are excluded. Seven checked-in synthetic fixtures are covered by the snapshot digest manifest. Their chain of custody is reviewed separately from permission to publish.
