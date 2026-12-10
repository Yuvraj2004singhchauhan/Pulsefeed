// Phase 02 baseline: 100 concurrent viewers paginating through the naive pull
// feed (GET /feed, direct Postgres JOIN). Run with `make loadtest`.
//
//   k6 run loadtest/baseline.js
//   VUS=200 DURATION=60s PAGES=3 k6 run loadtest/baseline.js
//
// `loadtest/viewers.json` is generated from the seeded database by
// `make viewers` (scripts/export_viewers.py).

import http from 'k6/http';
import { check, fail } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8000';
const VUS = Number(__ENV.VUS || 100);
const DURATION = __ENV.DURATION || '30s';
const PAGES = Number(__ENV.PAGES || 3);
const LIMIT = Number(__ENV.LIMIT || 20);

const viewers = JSON.parse(open('./viewers.json'));
if (!viewers.length) {
  fail('loadtest/viewers.json is empty; run `make viewers` after `make seed`');
}

export const options = {
  scenarios: {
    naive_pull_feed: {
      executor: 'constant-vus',
      vus: VUS,
      duration: DURATION,
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
  },
  // p(50)/p(99) are only computed for the stats listed here.
  summaryTrendStats: ['avg', 'min', 'med', 'p(50)', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  // Every VU gets a different seeded viewer; `__ITER` rotates the ordering.
  const viewer = viewers[(__VU - 1 + __ITER) % viewers.length];

  let cursor = null;
  for (let page = 0; page < PAGES; page++) {
    const query = `viewer_id=${viewer}&limit=${LIMIT}` + (cursor ? `&cursor=${cursor}` : '');
    const response = http.get(`${BASE_URL}/feed?${query}`);

    check(response, { 'feed returns 200': (r) => r.status === 200 });
    if (response.status !== 200) {
      return;
    }

    cursor = response.json('next_cursor');
    if (!cursor) {
      return; // short page: end of this viewer's feed
    }
  }
}

export function handleSummary(data) {
  const latency = data.metrics.http_req_duration.values;
  const failed = data.metrics.http_req_failed.values;
  const result = {
    scenario: 'phase-02 naive pull feed',
    vus: VUS,
    duration: DURATION,
    requests: data.metrics.http_reqs.values.count,
    req_per_sec: Number(data.metrics.http_reqs.values.rate.toFixed(1)),
    failed_rate: failed.rate,
    p50_ms: latency['p(50)'],
    p90_ms: latency['p(90)'],
    p99_ms: latency['p(99)'],
    max_ms: latency.max,
  };
  return { stdout: '\n' + JSON.stringify(result, null, 2) + '\n' };
}
