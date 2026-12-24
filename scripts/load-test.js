// Submits webhooks at a fixed rate, whether or not Conductor keeps up. Each body
// holds the time it was sent, for load-test.sh to work out the delivery time.
import grpc from 'k6/net/grpc';
import encoding from 'k6/encoding';
import { Counter } from 'k6/metrics';

const certs = '../.cluster/certs';
const tls = {
  cacerts: open(`${certs}/ca.crt`),
  cert: open(`${certs}/client.crt`),
  key: open(`${certs}/client.key`),
};

const client = new grpc.Client();
client.load(['../api/proto'], 'scheduler.proto');

const accepted = new Counter('accepted');
const refused = new Counter('refused');

export const options = {
  scenarios: {
    submit: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE),
      timeUnit: '1s',
      duration: __ENV.DURATION,
      preAllocatedVUs: 100,
      maxVUs: 1000,
    },
  },
  summaryTrendStats: ['p(50)', 'p(99)'],
};

export default function () {
  if (__ITER === 0) {
    client.connect('localhost:9101', { tls });
  }
  const reply = client.invoke(
    'proto.MasterService/SubmitJob',
    {
      url: 'http://localhost:8000/hook',
      body: encoding.b64encode(JSON.stringify({ sent: Date.now() })),
    },
    { metadata: { authorization: `Bearer ${__ENV.TOKEN}` }, timeout: '10s' },
  );
  if (reply.status === grpc.StatusOK) {
    accepted.add(1);
  } else {
    refused.add(1);
    console.error(reply.error.message);
  }
}

// One line: accepted, refused, never sent, p50 and p99 of the submission in ms.
export function handleSummary({ metrics }) {
  const count = (name) => (metrics[name] ? metrics[name].values.count : 0);
  const time = metrics.grpc_req_duration.values;
  return {
    stdout: [
      count('accepted'),
      count('refused'),
      count('dropped_iterations'),
      Math.round(time['p(50)']),
      Math.round(time['p(99)']),
    ].join(' ') + '\n',
  };
}
