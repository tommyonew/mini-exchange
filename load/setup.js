// The setup of one step, section 6.4 of the specification: every account gets cash and shares through the deposit endpoint.
import http from 'k6/http';
import exec from 'k6/execution';

export const SYMBOLS = ['ALFA', 'BETA', 'GAMA', 'DELT', 'EPSI', 'ZETA', 'IOTA', 'KAPA'];
export const ACCOUNTS = 2000;

const ASSETS = ['IDR', ...SYMBOLS];
const CASH = 1000000000000;
const SHARES = 1000000;

// Every deposit locks the balance of EXTERNAL for its asset. So more clients than assets would only wait for each other.
export const options = {
    scenarios: {
        deposits: {
            executor: 'shared-iterations', vus: ASSETS.length, iterations: ACCOUNTS * ASSETS.length, maxDuration: '5m',
        },
    },
};

export function post(path, body) {
    return http.post(`http://127.0.0.1:8080${path}`, body && JSON.stringify(body),
        { headers: { 'Content-Type': 'application/json' }, timeout: '10s' });
}

export default function () {
    const turn = exec.scenario.iterationInTest;
    const accountId = 1 + Math.floor(turn / ASSETS.length);
    const asset = ASSETS[turn % ASSETS.length];
    const reply = post('/internal/api/v1/deposits',
        { depositId: `${accountId}-${asset}`, accountId, asset, amount: asset === 'IDR' ? CASH : SHARES });
    if (reply.status !== 201) {
        exec.test.abort(`The deposit of ${asset} for account ${accountId} got ${reply.status}: ${reply.body || reply.error}`);
    }
}
