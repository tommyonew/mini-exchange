// The load of one step, section 6.4 of the specification, or its warm-up. RATE is the number of new orders per second. For burst
// it is the break rate. One request in ten is a cancel, so 9 orders need 10 requests.
import exec from 'k6/execution';
import { Counter, Trend } from 'k6/metrics';
import { ACCOUNTS, SYMBOLS, post } from './setup.js';

const RATE = Number(__ENV.RATE);

// Requests in 18 seconds, so that also half a rate is a whole number: 20 of them for one order per second.
const LOADS = {
    // The same for all scenarios and rates. It has the orders of the scenario.
    warm_up: { warm_up: arrivals(20 * 200, 0, 30) },
    spread: { base: arrivals(20 * RATE, 0, 60) },
    hot: { base: arrivals(20 * RATE, 0, 60) },
    // The peak comes on top of the base: 0.5 + 2.5 is three times the break rate.
    burst: { base: arrivals(10 * RATE, 0, 60), peak: arrivals(50 * RATE, 30, 5) },
};
const LOAD = LOADS[__ENV.LOAD];
const HOT_SHARE = 0.8;

// k6 starts each request on time, also when earlier replies are late. It drops a request only when every user still
// waits for a reply. There is one user for each request of a second, so then the oldest reply is a second late.
function arrivals(rate, start, seconds) {
    return {
        executor: 'constant-arrival-rate', rate, timeUnit: '18s', startTime: `${start}s`, duration: `${seconds}s`,
        preAllocatedVUs: Math.ceil(rate / 18),
    };
}

export const options = {
    scenarios: LOAD,
    summaryTrendStats: ['count', 'min', 'med', 'p(95)', 'p(99)', 'max'],
    // Without this, k6 keeps numbers for each URL, and every cancel has its own.
    systemTags: ['scenario'],
    // They have no limits. k6 only counts what is named here for each load alone.
    thresholds: Object.fromEntries(Object.keys(LOAD).flatMap(load =>
        ['dropped_iterations', 'slow', 'late'].map(name => [`${name}{scenario:${load}}`, []]))),
};

const NO_REPLY = 0;
const REPLY_LIMIT = 10000;
const STATUSES = [NO_REPLY, 200, 201, 202, 400, 404, 409, 422, 500, 503, 'other'];
const replies = {};
for (const kind of ['order', 'cancel']) {
    STATUSES.forEach(status => { replies[`${kind}_${status}`] = new Counter(`${kind}_${status}`); });
}
const failed = new Counter('failed');
const sentAt = new Trend('sent_at');
const endedAt = new Trend('ended_at');
const replyTime = new Trend('reply_time');
const slow = new Counter('slow');
const late = new Trend('late');
const cancels = new Counter('cancels');

// Mulberry32, a small generator of random numbers from 0 to 1.
function randomFrom(seed) {
    let state = seed | 0;
    return () => {
        state = (state + 0x6D2B79F5) | 0;
        let mixed = Math.imul(state ^ (state >>> 15), 1 | state);
        mixed = (mixed + Math.imul(mixed ^ (mixed >>> 7), 61 | mixed)) ^ mixed;
        return ((mixed ^ (mixed >>> 14)) >>> 0) / 2 ** 32;
    };
}

// So no two orders of a step have the same number, also not one of the warm-up and one of the step.
const FIRST_NUMBERS = { base: 0, peak: 10000000, warm_up: 20000000 };
// Each request has its own random numbers. So a seed gives the same orders, whichever user sends them. Seeds that are
// neighbours start far away from each other.
const origin = randomFrom(Number(__ENV.SEED))() * 2 ** 32;

function isTurnOfCancel(number) {
    const ten = Math.floor(number / 10);
    return number % 10 === Math.floor(randomFrom(origin - 1 - ten)() * 10);
}

// The other time of k6, http_req_duration, leaves out the wait for a connection. A reply that never came counts with
// the whole time limit of post, so that it cannot make the numbers better.
function send(kind, path, body, isRight) {
    sentAt.add(Date.now());
    const reply = post(path, body);
    endedAt.add(Date.now());
    (replies[`${kind}_${reply.status}`] || replies[`${kind}_other`]).add(1);
    const time = reply.status === NO_REPLY ? REPLY_LIMIT : reply.timings.blocked + reply.timings.duration;
    replyTime.add(time);
    slow.add(time >= 1000 ? 1 : 0);
    failed.add(isRight(reply) ? 0 : 1);
    if (!isRight(reply) && !hasComplained) {
        hasComplained = true;
        console.error(`${kind} got ${reply.status} ${codeOf(reply) || reply.error}`);
    }
    return reply;
}

function codeOf(reply) {
    const [, code] = /"code":"(\w+)"/.exec(reply.body) || [];
    return code;
}

function place(number, random) {
    const pick = count => Math.floor(random() * count);
    const isHot = __ENV.SCENARIO === 'hot' && random() < HOT_SHARE;
    const otherSymbols = __ENV.SCENARIO === 'hot' ? SYMBOLS.slice(1) : SYMBOLS;
    const reply = send('order', '/api/v1/orders', {
        accountId: 1 + pick(ACCOUNTS),
        clientOrderId: `${exec.scenario.name}-${number}`,
        symbol: isHot ? SYMBOLS[0] : otherSymbols[pick(otherSymbols.length)],
        side: random() < 0.5 ? 'BUY' : 'SELL',
        limitPrice: 9900 + 10 * pick(21),
        quantity: 1 + pick(10),
    }, answer => answer.status === 201);
    if (reply.status === 201) {
        placed.push(reply.json('orderId'));
    }
}

// The order can be filled or cancelled already. The exchange then says so, and that is a right answer.
function cancel(orderId) {
    send('cancel', `/api/v1/orders/${orderId}/cancel`, null, reply => [200, 202].includes(reply.status)
        || (reply.status === 409 && codeOf(reply) === 'ORDER_ALREADY_FILLED'));
}

// Each user cancels only orders that it has placed itself, the newest one first. A user without one places an order
// first, and cancels at its next turn.
const placed = [];
let owedCancels = 0;
let hasComplained = false;

export default function () {
    const { rate } = LOAD[exec.scenario.name];
    late.add(Date.now() - exec.scenario.startTime - exec.scenario.iterationInTest * 18000 / rate);
    const number = FIRST_NUMBERS[exec.scenario.name] + exec.scenario.iterationInTest;
    owedCancels += isTurnOfCancel(number) ? 1 : 0;
    if (owedCancels > 0 && placed.length > 0) {
        owedCancels -= 1;
        cancels.add(1);
        cancel(placed.pop());
    } else {
        place(number, randomFrom(origin + number));
    }
}

// Requests start evenly. So when every user waits, the oldest request is a second old. With each request that k6 then
// drops, one more gets that old, until it is one for each user. But when k6 itself stood still, it starts the late
// requests at once and drops the rest, and few replies take a second. The limit is half of what the first case gives.
//
// After a standstill of just a second, a few slow replies are enough for that. But then k6 has also started requests
// late. A dropped request has no number, so each one makes all later requests look late by one gap. More than that
// comes from k6 itself.
function hasReasonToDrop({ users, dropped, slow, late_p99: late, gap_ms: gap }) {
    return dropped === 0 || (slow >= Math.min(dropped, users) / 2 && late <= dropped * gap + 100);
}

// An error of k6 must not look like a break point. So this says why the numbers do not belong to the load that was
// asked for. A value that is missing makes each comparison false.
function findProblems(step) {
    const loads = Object.values(LOAD);
    const requests = loads.reduce((sum, { rate, duration }) => sum + rate / 18 * parseInt(duration, 10), 0);
    const span = step.last_ms - step.first_ms;
    return [
        // At a high rate, k6 ends a few milliseconds late.
        [Math.abs(step.sent + step.dropped - requests) <= 2 + requests / 1000,
            `k6 has started ${step.sent + step.dropped} requests instead of ${Math.round(requests)}`],
        [step.answered === step.sent, `${step.answered} of ${step.sent} requests have an end`],
        [Math.abs(span - 1000 * parseInt(loads[0].duration, 10)) < 2000, `the requests came in ${span} ms`],
        [step.dropped > 0 || step.late_p99 <= 100, `k6 has started 1% of the requests ${step.late_p99} ms late`],
        [step.loads.reduce((sum, load) => sum + load.dropped, 0) === step.dropped, 'the loads miss dropped requests'],
        [step.loads.every(hasReasonToDrop), `k6 has dropped requests by itself: ${JSON.stringify(step.loads)}`],
        [step.dropped + step.failed > 0 || Math.abs(step.cancels - step.sent / 10) <= step.sent / 100 + 2,
            `${step.cancels} of ${step.sent} requests were cancels`],
    ].filter(([isRight]) => !isRight).map(([, problem]) => problem);
}

export function handleSummary(data) {
    const value = (name, stat) => data.metrics[name] && data.metrics[name].values[stat];
    const counts = Object.keys(replies).map(name => [name, value(name, 'count')]).filter(([, count]) => count > 0);
    const step = {
        sent: value('sent_at', 'count'),
        answered: value('reply_time', 'count'),
        failed: value('failed', 'count'),
        // k6 has this number only when it has dropped something. The sum below proves it.
        dropped: value('dropped_iterations', 'count') || 0,
        loads: Object.entries(LOAD).map(([name, load]) => ({
            name,
            users: load.preAllocatedVUs,
            gap_ms: 18000 / load.rate,
            dropped: value(`dropped_iterations{scenario:${name}}`, 'count') || 0,
            slow: value(`slow{scenario:${name}}`, 'count'),
            late_p99: value(`late{scenario:${name}}`, 'p(99)'),
        })),
        cancels: value('cancels', 'count'),
        replies: Object.fromEntries(counts),
        late_p99: value('late', 'p(99)'),
        first_ms: value('sent_at', 'min'),
        last_ms: value('sent_at', 'max'),
        end_ms: value('ended_at', 'max'),
        reply_p50: value('reply_time', 'med'),
        reply_p95: value('reply_time', 'p(95)'),
        reply_p99: value('reply_time', 'p(99)'),
    };
    return { [__ENV.RESULT]: JSON.stringify({ ...step, problems: findProblems(step) }) };
}
