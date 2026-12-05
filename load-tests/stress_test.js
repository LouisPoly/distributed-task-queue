import http from 'k6/http';
import { check } from 'k6';

export const options = {
  stages: [
    { duration: '15s', target: 100 },
    { duration: '30s', target: 1000 },
    { duration: '15s', target: 0 },
  ],
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<20'],
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';

export default function () {
  const idempotencyKey = `k6-${__VU}-${__ITER}-${Date.now()}`;
  const payload = JSON.stringify({
    jobType: 'compute',
    priority: __ITER % 5 === 0 ? 5 : 0,
    payload: {
      iterations: 300,
      durationMs: 10,
    },
  });

  const res = http.post(`${BASE_URL}/api/v1/jobs`, payload, {
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key': idempotencyKey,
      'X-Bypass-RateLimit': 'internal-loadtest',
    },
  });

  check(res, {
    'status is 202': (r) => r.status === 202,
    'returns job_id': (r) => Boolean(r.json('job_id')),
  });
}
