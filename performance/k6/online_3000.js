import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter } from 'k6/metrics';

const baseURL = __ENV.BASE_URL || 'http://127.0.0.1:18088';
const readRequests = new Counter('online_read_requests');
const writeRequests = new Counter('online_write_requests');

export const options = {
  scenarios: {
    online_users: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: '30s', target: 500 },
        { duration: '30s', target: 1000 },
        { duration: '1m', target: 2000 },
        { duration: '1m', target: 3000 },
        { duration: __ENV.HOLD_DURATION || '5m', target: 3000 },
        { duration: '1m', target: 0 },
      ],
      gracefulRampDown: '30s',
    },
  },
  thresholds: {
    checks: ['rate>0.99'],
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<250', 'p(99)<500'],
    'http_req_duration{name:orders-read}': ['p(95)<200'],
    'http_req_duration{name:orders-create-online}': ['p(95)<300'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'],
};

export function setup() {
  const response = http.post(`${baseURL}/orders`, JSON.stringify({
    applicant_id: '11111111-1111-1111-1111-111111111111',
    title: 'Shared order for online-user reads',
    description: 'Created by k6 setup',
  }), {
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key': `online-setup-${Date.now()}`,
    },
    tags: { name: 'orders-setup' },
  });
  if (response.status !== 201) {
    throw new Error(`setup failed: status=${response.status} body=${response.body}`);
  }
  return { orderID: response.json('id') };
}

export default function (data) {
  if (Math.random() < 0.95) {
    const response = http.get(`${baseURL}/orders/${data.orderID}`, {
      tags: { name: 'orders-read' },
    });
    readRequests.add(1);
    check(response, { 'read returns 200': (value) => value.status === 200 });
  } else {
    const key = `online-create-${__VU}-${__ITER}-${Date.now()}`;
    const response = http.post(`${baseURL}/orders`, JSON.stringify({
      applicant_id: '11111111-1111-1111-1111-111111111111',
      title: 'Online-user work order',
      description: 'Low-frequency mixed workload',
    }), {
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': key,
      },
      tags: { name: 'orders-create-online' },
    });
    writeRequests.add(1);
    check(response, { 'create returns 201': (value) => value.status === 201 });
  }
  sleep(5 + Math.random() * 10);
}
