import http from 'k6/http';
import { check } from 'k6';
export const options = { scenarios: { submissions: { executor: 'constant-arrival-rate', rate: Number(__ENV.RATE || 12), timeUnit: '1s', duration: __ENV.DURATION || '1m', preAllocatedVUs: 50, maxVUs: 200 } } };
export default function () {
  const response = http.post(`${__ENV.BASE_URL || 'http://localhost:8080'}/v1/runs`, JSON.stringify({query: 'k6 synthetic test'}), {headers: {'Content-Type': 'application/json', 'Authorization': `Bearer ${__ENV.TOKEN || 'demo-token'}`, 'Idempotency-Key': `${__ENV.RUN_ID || 'local'}-${__VU}-${__ITER}`}});
  check(response, {'accepted': r => r.status === 202});
}
