// The load of one step, section 6.4 of the specification. RATE is the number of new orders per second. For burst it is the break
// rate. One request in ten is a cancel, so 9 orders need 10 requests.
import exec from 'k6/execution';
import { Counter, Trend } from 'k6/metrics';
import { ACCOUNTS, SYMBOLS, post } from './setup.js';

const RATE = Number(__ENV.RATE);

// Requests in 18 seconds, so that also half a rate is a whole number: 20 of them for one order per second.
const LOADS = {
    spread: { base: arrivals(20 * RATE, '0s', '60s') },
    hot: { base: arrivals(20 * RATE, '0s', '60s') },
    // The peak comes on top of the base: 0.5 + 2.5 is three times the break rate.
    burst: { base: arrivals(10 * RATE, '0s', '60s'), peak: arrivals(50 * RATE, '30s', '5s') },
};
const HOT_SHARE = 0.8;

// k6 starts each request on time, also when earlier replies are late. It drops a request when every user still waits for
// a reply. There is one user for each request of a second, so this happens only when the replies need a second on average.
function arrivals(rate, startTime, duration) {
    return {
        executor: 'constant-arrival-rate', rate, timeUnit: '18s', startTime, duration,
        preAllocatedVUs: Math.ceil(rate / 18),
    };
}

export const options = {
    scenarios: LOADS[__ENV.SCENARIO],
    summaryTrendStats: ['count', 'min', 'med', 'p(95)', 'p(99)', 'max'],
};

const NO_REPLY = 0;
const STATUSES = [NO_REPLY, 200, 201, 202, 400, 404, 409, 422, 500, 503, 'other'];
const replies = {};
for (const kind of ['order', 'cancel']) {
    STATUSES.forEach(status => { replies[`${kind}_${status}`] = new Counter(`${kind}_${status}`); });
}
const failed = new Counter('failed');
const sentAt = new Trend('sent_at');
const endedAt = new Trend('ended_at');
const replyTime = new Trend('reply_time');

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

const PEAK_OFFSET = 10000000;
// Each request has its own random numbers. So a seed gives the same orders, whichever user sends them. Seeds that are
// neighbours start far away from each other.
const origin = randomFrom(Number(__ENV.SEED))() * 2 ** 32;

function isTurnOfCancel(number) {
    const ten = Math.floor(number / 10);
    return number % 10 === Math.floor(randomFrom(origin - 1 - ten)() * 10);
}

function send(kind, path, body, isRight) {
    sentAt.add(Date.now());
    const reply = post(path, body);
    endedAt.add(Date.now());
    (replies[`${kind}_${reply.status}`] || replies[`${kind}_other`]).add(1);
    replyTime.add(reply.timings.blocked + reply.timings.duration);
    failed.add(isRight(reply) ? 0 : 1);
    return reply;
}

function place(number, random) {
    const pick = count => Math.floor(random() * count);
    const isHot = __ENV.SCENARIO === 'hot' && random() < HOT_SHARE;
    const otherSymbols = __ENV.SCENARIO === 'hot' ? SYMBOLS.slice(1) : SYMBOLS;
    const reply = send('order', '/api/v1/orders', {
        accountId: 1 + pick(ACCOUNTS),
        clientOrderId: `load-${number}`,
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
        || (reply.status === 409 && reply.json('code') === 'ORDER_ALREADY_FILLED'));
}

// Each user cancels only orders that it has placed itself, the newest one first. A user without one places an order
// first, and cancels at its next turn.
const placed = [];
let owedCancels = 0;

export default function () {
    const number = exec.scenario.iterationInTest + (exec.scenario.name === 'peak' ? PEAK_OFFSET : 0);
    owedCancels += isTurnOfCancel(number) ? 1 : 0;
    if (owedCancels > 0 && placed.length > 0) {
        owedCancels -= 1;
        cancel(placed.pop());
    } else {
        place(number, randomFrom(origin + number));
    }
}

export function handleSummary(data) {
    const value = (name, stat) => data.metrics[name] && data.metrics[name].values[stat];
    const counts = Object.keys(replies).map(name => [name, value(name, 'count')]).filter(([, count]) => count > 0);
    return {
        'k6.json': JSON.stringify({
            sent: value('sent_at', 'count'),
            answered: value('reply_time', 'count'),
            dropped: value('dropped_iterations', 'count') || 0,
            failed: value('failed', 'count'),
            replies: Object.fromEntries(counts),
            first_ms: value('sent_at', 'min'),
            last_ms: value('sent_at', 'max'),
            end_ms: value('ended_at', 'max'),
            reply_p50: value('reply_time', 'med'),
            reply_p95: value('reply_time', 'p(95)'),
            reply_p99: value('reply_time', 'p(99)'),
        }),
    };
}
