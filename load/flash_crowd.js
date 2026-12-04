import { check, sleep } from 'k6';
import exec from 'k6/execution';
import http from 'k6/http';
import { Counter, Trend } from 'k6/metrics';

const baseUrl = __ENV.TICKETING_URL;
const eventId = Number(__ENV.EVENT_ID);
const seatCount = Number(__ENV.SEATS || '1');
const virtualUsers = Number(__ENV.VIRTUAL_USERS || '20');
const faultRun = __ENV.SCENARIO === 'fault';
const workerCrash = faultRun && __ENV.CRASH_SERVICE === 'worker';
const arrivalRate = Number(__ENV.ARRIVAL_RATE || '0');
const decisionLatency = new Trend('decision_latency_ms', true);
const submissionLatency = new Trend('submission_latency_ms', true);
const decisions = new Counter('decisions');
const confirmed = new Counter('confirmed_bookings');

http.setResponseCallback(http.expectedStatuses(200, 201, 202, 409));

export const options = {
    scenarios: faultRun ? {
        sustained_load: {
            executor: 'constant-arrival-rate',
            rate: arrivalRate,
            duration: `${__ENV.DURATION_SECONDS}s`,
            preAllocatedVUs: workerCrash ? arrivalRate * 8 : 20,
            maxVUs: workerCrash ? arrivalRate * 10 : 80,
        },
    } : {
        flash_crowd: {
            executor: 'per-vu-iterations',
            vus: virtualUsers,
            iterations: 1,
            maxDuration: '30s',
        },
    },
    summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)'],
    thresholds: faultRun || __ENV.ALLOW_UNRESOLVED === 'true' ? {} : {
        checks: ['rate==1'],
        decisions: [`count==${virtualUsers}`],
    },
};

function submit(attempt) {
    return http.post(`${baseUrl}/events/${eventId}/reservations`, JSON.stringify(attempt), {
        headers: { 'Content-Type': 'application/json' },
        timeout: faultRun ? '2s' : '15s',
        tags: { name: 'submit_reservation' },
    });
}

function isTransient(statusCode) {
    return [0, 502, 503, 504].includes(statusCode);
}

function readReservation(response, attempt) {
    try {
        const body = response.json();
        if (body && body.event_id === eventId && body.seat_id === attempt.seat_id
            && body.request_id === attempt.request_id && body.user_id === attempt.user_id) {
            return body.status;
        }
    } catch (_) {
        // The receipt records client or server errors as unresolved requests.
    }
    return null;
}

export default function () {
    const index = exec.scenario.iterationInTest + 1;
    const suffix = eventId.toString(16).padStart(8, '0') + index.toString(16).padStart(4, '0');
    const attempt = {
        request_id: `00000000-0000-4000-8000-${suffix}`,
        user_id: `k6-customer-${index}`,
        seat_id: ((index - 1) % seatCount) + 1,
    };
    const start = Date.now();
    let response = submit(attempt);
    const firstStatus = response.status;
    const retried = faultRun && isTransient(firstStatus);
    if (retried) {
        sleep(0.05);
        response = submit(attempt);
    }
    const submittedAt = Date.now();
    submissionLatency.add(submittedAt - start);

    let outcome = readReservation(response, attempt);
    let observedPending = false;
    let lastPollStatus = null;
    let pollError = '';
    if (response.status === 202 && outcome === 'pending') {
        const deadline = start + 20000;
        while (outcome === 'pending' && Date.now() < deadline) {
            const poll = http.get(`${baseUrl}/reservations/${attempt.request_id}`, {
                timeout: '2s',
                tags: { name: 'reservation_status' },
            });
            lastPollStatus = poll.status;
            if (poll.status === 200) {
                outcome = readReservation(poll, attempt);
                observedPending ||= outcome === 'pending';
            } else if (!(faultRun && isTransient(poll.status))) {
                outcome = null;
                pollError = readError(poll);
            }
            if (outcome === 'pending') {
                sleep(workerCrash ? 0.25 : 0.05);
            }
        }
    } else if (!((response.status === 201 && outcome === 'confirmed')
        || (response.status === 409 && outcome === 'rejected'))) {
        outcome = null;
    }

    const finishedAt = Date.now();
    const completed = outcome === 'confirmed' || outcome === 'rejected';
    check(completed, { 'reservation reached a final decision': (value) => value });
    if (completed) {
        decisions.add(1);
        decisionLatency.add(finishedAt - start);
        confirmed.add(outcome === 'confirmed' ? 1 : 0);
    }
    console.log(`receipt ${JSON.stringify({
        ...attempt,
        status: completed ? outcome : 'unresolved',
        submit_status: response.status,
        first_submit_status: firstStatus,
        retried,
        observed_pending: observedPending,
        last_poll_status: lastPollStatus,
        error_detail: completed ? '' : (pollError || readError(response)),
        started_at_ms: start,
        submitted_at_ms: submittedAt,
        finished_at_ms: finishedAt,
        upstream: (response.headers['X-Ticketing-Upstream'] || '').split(',').pop().trim(),
    })}`);
}

function readError(response) {
    try {
        const detail = response.json('detail');
        if (typeof detail === 'string') return detail;
    } catch (_) {
        // Gateway failures and connection timeouts can lack a JSON response.
    }
    return response.error || '';
}
