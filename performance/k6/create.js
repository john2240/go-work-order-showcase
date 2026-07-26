import http from 'k6/http';
import { check } from 'k6';

const rate = Number(__ENV.RATE || 100);
const duration = __ENV.DURATION || '30s';
const baseURL = __ENV.BASE_URL || 'http://127.0.0.1:8088';

export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'],
  scenarios: {
    create_orders: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration,
      preAllocatedVUs: Number(__ENV.PRE_ALLOCATED_VUS || 20),
      maxVUs: Number(__ENV.MAX_VUS || 100),
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    'http_req_duration{name:orders-create}': ['p(95)<100', 'p(99)<250'],
  },
};

export default function () {
  const key = `create-${__VU}-${__ITER}-${Date.now()}`;
  const response = http.post(`${baseURL}/orders`, JSON.stringify({
    applicant_id: '11111111-1111-1111-1111-111111111111',
    title: 'k6 create benchmark',
    description: 'PostgreSQL transaction and Outbox event',
  }), {
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key': key,
    },
    tags: { name: 'orders-create' },
  });
  check(response, { 'create returns 201': (value) => value.status === 201 });
}
