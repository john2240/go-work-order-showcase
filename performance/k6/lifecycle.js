import http from 'k6/http';
import { check } from 'k6';

const baseURL = __ENV.BASE_URL || 'http://127.0.0.1:8088';
const applicantID = '11111111-1111-1111-1111-111111111111';
const providerID = '22222222-2222-2222-2222-222222222222';

export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'],
  scenarios: {
    lifecycle: {
      executor: 'constant-vus',
      vus: Number(__ENV.VUS || 20),
      duration: __ENV.DURATION || '30s',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<150', 'p(99)<300'],
    checks: ['rate>0.99'],
  },
};

function command(orderID, action, version, body, sequence) {
  return http.post(`${baseURL}/orders/${orderID}/${action}`, JSON.stringify(body), {
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key': `${action}-${__VU}-${__ITER}-${sequence}-${Date.now()}`,
      'If-Match': `"${version}"`,
    },
    tags: { name: `orders-${action}` },
  });
}

export default function () {
  const sequence = `${__VU}-${__ITER}`;
  const create = http.post(`${baseURL}/orders`, JSON.stringify({
    applicant_id: applicantID,
    title: 'k6 lifecycle benchmark',
    description: 'complete state-machine path',
  }), {
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key': `create-${sequence}-${Date.now()}`,
    },
    tags: { name: 'orders-create' },
  });
  if (!check(create, { 'create 201': (value) => value.status === 201 })) return;
  const orderID = create.json('id');

  const steps = [
    ['assign', 1, { actor_id: '33333333-3333-3333-3333-333333333333', provider_id: providerID }, 200],
    ['accept', 2, { actor_id: providerID }, 200],
    ['start', 3, { actor_id: providerID }, 200],
    ['complete', 4, { actor_id: providerID }, 200],
    ['review', 5, { actor_id: applicantID, rating: 5, review: 'completed by k6' }, 200],
  ];
  for (const [action, version, body, expected] of steps) {
    const response = command(orderID, action, version, body, sequence);
    if (!check(response, { [`${action} ${expected}`]: (value) => value.status === expected })) return;
  }
}
