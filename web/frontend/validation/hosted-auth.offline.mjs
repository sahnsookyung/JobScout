import assert from 'node:assert/strict';
import test from 'node:test';
import { chromium } from '@playwright/test';
import { exerciseAuth, stagingSite } from './hosted-auth.mjs';

const site = new URL('https://staging.example.test/workshop/');
const env = { JOBSCOUT_LIVE_AUTH: 'staging', JOBSCOUT_STAGING_URL: site.href };

test('blocks missing opt-in, unsafe roots and production before navigation', async () => {
    const unexpected = () => assert.fail('Unexpected network call');
    await assert.rejects(stagingSite({ ...env, JOBSCOUT_LIVE_AUTH: '' }, unexpected), /Set/);
    for (const url of [
        'invalid', 'http://staging.example.test', 'https://user@staging.example.test/',
        'https://prod.example.test/', site.href + '?query', site.href + '#fragment',
    ]) {
        await assert.rejects(stagingSite({ ...env, JOBSCOUT_STAGING_URL: url }, unexpected), /HTTPS/);
    }
    await assert.rejects(stagingSite({ ...env, DEBUG: '*' }, unexpected), /debug logging/);
    assert.equal((await stagingSite(env, unexpected)).href, site.href);
});

test('requires staging attestation on a custom hostname', async () => {
    const custom = { ...env, JOBSCOUT_STAGING_URL: 'https://preview.example.test' };
    await assert.rejects(stagingSite(custom, async () => new Response()), /staging label/);
    const authorized = await stagingSite(custom, async (_, options) => {
        assert.equal(options.method, 'HEAD');
        assert.equal(options.redirect, 'error');
        assert.equal(options.credentials, 'omit');
        return new Response(null, { headers: { 'X-JobScout-Environment': 'staging' } });
    });
    assert.equal(authorized.href, custom.JOBSCOUT_STAGING_URL + '/');
});

// The offline page represents the public UI contract only. Google and Turnstile
// never load and no browser request can leave this intercepted, offline context.
const shell = `<main></main><script>
const api = 'api/cloud/auth/';
const root = document.querySelector('main');
const signedOut = () => {
    root.innerHTML = '<p>Continue with Google</p><button>Fixture sign-in</button>';
    root.querySelector('button').onclick = async () => {
        await fetch(api + 'google/exchange', {method: 'POST'});
        await restore();
    };
};
async function restore() {
    const response = await fetch(api + 'me');
    if (!response.ok) return signedOut();
    const user = await response.json();
    const open = indexedDB.open('jobscout-resume', 2);
    open.onupgradeneeded = () => open.result.createObjectStore('resumes', {keyPath: 'key'});
    open.onsuccess = () => open.result.close();
    localStorage.setItem('jobscout_tenant_id', 'workspace');
    sessionStorage.setItem('jobscout_turnstile_verified', '1');
    root.innerHTML = '<div id="cloudflare-turnstile"></div><button>Open profile menu</button>';
    root.querySelector('button').onclick = () => {
        root.innerHTML = '<section id="profile-panel">' + user.email + ' Workshop<button>Sign out</button></section>';
        root.querySelector('button').onclick = async () => {
            await fetch(api + 'logout', {method: 'POST'});
            localStorage.clear();
            sessionStorage.clear();
            const db = indexedDB.open('jobscout-resume');
            db.onsuccess = () => {
                db.result.transaction('resumes', 'readwrite').objectStore('resumes').clear();
                db.result.close();
                signedOut();
            };
        };
    };
}
restore();
</script>`;

test('round trips two distinct accounts through logout, Back and reload offline', async t => {
    const browser = await chromium.launch({ headless: true });
    t.after(() => browser.close());
    const context = await browser.newContext({ serviceWorkers: 'block', offline: true });
    const page = await context.newPage();
    page.setDefaultTimeout(3_000);
    const users = ['A', 'B', 'A'];
    let account;
    let logouts = 0;
    await context.route('**/*', async route => {
        const url = new URL(route.request().url());
        if (url.origin !== site.origin) return route.abort();
        switch (url.pathname.slice(site.pathname.length)) {
            case '': return route.fulfill({ contentType: 'text/html', body: shell });
            case 'api/cloud/auth/google/exchange':
                account = users.shift();
                return route.fulfill({ json: {} });
            case 'api/cloud/auth/me':
                return account ? route.fulfill({ json: {
                    id: account, email: account + '@example.test', token_kind: 'browser_session',
                } }) : route.fulfill({ status: 401 });
            case 'api/cloud/auth/tenants':
                return route.fulfill({ json: [{ id: 'workspace', name: 'Workshop' }] });
            case 'api/cloud/auth/logout':
                account = null;
                logouts++;
                return route.fulfill({ status: 204 });
            default: return route.abort();
        }
    });
    await exerciseAuth(page, site, message => {
        if (message.startsWith('Sign in manually')) void page.getByText('Fixture sign-in').click();
    }, async () => {});
    assert.equal(logouts, 3);
    assert.equal(users.length, 0);
    assert.equal(account, null);
});
