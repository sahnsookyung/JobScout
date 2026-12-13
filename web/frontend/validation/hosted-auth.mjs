// Deliberately outside the Playwright runner. Its reporters, traces and failure
// artifacts must never receive Google credentials, browser cookies or challenges.
import { pathToFileURL } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';

class Blocked extends Error {}
class CheckFailed extends Error {}

function check(condition, safeMessage) {
    if (!condition) throw new CheckFailed(safeMessage);
}

export async function stagingSite(env, request = fetch) {
    if (env.JOBSCOUT_LIVE_AUTH !== 'staging' || !env.JOBSCOUT_STAGING_URL) {
        throw new Blocked('Set JOBSCOUT_LIVE_AUTH=staging and JOBSCOUT_STAGING_URL.');
    }
    if (env.DEBUG || env.PWDEBUG || env.NODE_DEBUG) {
        throw new Blocked('Disable browser and Node debug logging before live validation.');
    }
    const site = URL.canParse(env.JOBSCOUT_STAGING_URL) ? new URL(env.JOBSCOUT_STAGING_URL) : null;
    if (!site || site.protocol !== 'https:' || site.username || site.password || site.search || site.hash
        || !/^\/[a-zA-Z0-9_/-]*$/.test(site.pathname) || /(^|[.-])(prod|production)([.-]|$)/i.test(site.hostname)) {
        throw new Blocked('Use an HTTPS staging application root without credentials, query or fragment.');
    }
    if (!site.pathname.endsWith('/')) site.pathname += '/';
    if (!/(^|[.-])(stage|staging|stg)([.-]|$)/i.test(site.hostname)) {
        const response = await request(site, {
            method: 'HEAD', redirect: 'error', credentials: 'omit', signal: AbortSignal.timeout(10_000),
        }).catch(() => null);
        if (!response?.ok || response.headers.get('x-jobscout-environment') !== 'staging') {
            throw new Blocked('The host is missing a staging label or X-JobScout-Environment staging header.');
        }
    }
    return site;
}

const profile = page => page.getByRole('button', { name: 'Open profile menu', exact: true });
const login = page => page.getByText('Continue with Google', { exact: true });

async function assertSignedOut(page, api, verifyServer = false) {
    await login(page).waitFor();
    check(await profile(page).count() === 0, 'Private dashboard remained visible.');
    // Check keys only. Never read the stored challenge or any authentication cookie.
    await page.waitForFunction(async () => {
        const privateKeys = ['jobscout_auth', 'jobscout_show_hidden', 'jobscout_llm_ordering', 'jobscout_tenant_id'];
        if ([...Object.keys(localStorage), ...Object.keys(sessionStorage)].some(
            key => privateKeys.includes(key) || key.startsWith('jobscout_turnstile_')
        )) return false;
        if (!(await indexedDB.databases()).some(db => db.name === 'jobscout-resume')) return true;
        return new Promise((resolve, reject) => {
            const open = indexedDB.open('jobscout-resume');
            open.onerror = () => reject(open.error);
            open.onsuccess = () => {
                const db = open.result;
                const count = db.transaction('resumes').objectStore('resumes').count();
                count.onerror = () => reject(count.error);
                count.onsuccess = () => resolve(count.result === 0);
                db.close();
            };
        });
    }, undefined, { timeout: 10_000 });
    if (verifyServer) {
        const status = await page.evaluate(async url => (await fetch(url, {
            cache: 'no-store', redirect: 'error', signal: AbortSignal.timeout(10_000),
        })).status, api + 'me');
        check(status === 401, 'The server did not reject the signed-out browser.');
    }
}

async function verifyProfile(page, api, seedCleanup) {
    await profile(page).click();
    await page.locator('#profile-panel').waitFor();
    // Compare identity inside the page. Only opaque digests leave the browser.
    const identity = await page.evaluate(async ({ api, seedCleanup }) => {
        const checked = async path => {
            const response = await fetch(api + path, {
                cache: 'no-store', redirect: 'error', signal: AbortSignal.timeout(10_000),
            });
            if (!response.ok) throw new Error('Session lookup failed');
            return response.json();
        };
        const [user, tenants] = await Promise.all([checked('me'), checked('tenants')]);
        const workspace = tenants.find(t => t.id === localStorage.getItem('jobscout_tenant_id'));
        const panel = document.querySelector('#profile-panel').textContent;
        if (!user.id || !user.email || user.token_kind !== 'browser_session'
            || !panel.includes(user.email) || !workspace?.name || !panel.includes(workspace.name)
            || 'jobscout_auth' in localStorage || 'jobscout_auth' in sessionStorage) return null;
        if (seedCleanup) {
            // Synthetic, local-only data exercises the actual owner cleanup on logout.
            localStorage.setItem('jobscout_show_hidden', 'false');
            localStorage.setItem('jobscout_llm_ordering', 'false');
            await new Promise((resolve, reject) => {
                const open = indexedDB.open('jobscout-resume');
                open.onerror = () => reject(open.error);
                open.onsuccess = () => {
                    const db = open.result;
                    const tx = db.transaction('resumes', 'readwrite');
                    tx.objectStore('resumes').put({
                        key: user.id + ':validation', owner_id: user.id, hash: 'validation',
                        timestamp: Date.now(), file: new Blob([]), filename: 'validation.txt',
                    });
                    tx.oncomplete = resolve;
                    tx.onabort = () => reject(tx.error);
                    db.close();
                };
            });
        }
        const digest = async value => Array.from(new Uint8Array(
            await crypto.subtle.digest('SHA-256', new TextEncoder().encode(value))
        )).join('.');
        return { account: await digest(user.id), workspace: await digest(workspace.id) };
    }, { api, seedCleanup });
    check(identity, 'The profile did not match its browser session and verified workspace.');
    return identity;
}

export async function exerciseAuth(page, site, report, pause = delay) {
    const api = new URL('api/cloud/auth/', site).href;
    const load = async action => {
        const response = await action;
        check(response?.ok() && new URL(page.url()).origin === site.origin, 'Unexpected application navigation.');
    };
    const post = (endpoint, timeout) => page.waitForResponse(response =>
        response.url() === api + endpoint && response.request().method() === 'POST', { timeout });
    await load(page.goto(site.href, { waitUntil: 'domcontentloaded' }));
    await assertSignedOut(page, api);
    let first;
    for (const step of ['new disposable account A', 'different disposable account B', 'returning account A']) {
        report('Sign in manually with Google using ' + step + '. Complete the security check in the browser.');
        const exchange = await post('google/exchange', 300_000);
        check(exchange.ok(), 'Google exchange failed.');
        await profile(page).waitFor();
        await page.waitForFunction(() =>
            document.getElementById('cloudflare-turnstile')
            && sessionStorage.getItem('jobscout_turnstile_verified') === '1'
            && !document.querySelector('[aria-label="Security check"]'), undefined, { timeout: 180_000 });
        report('Checking the session and workspace after sign-in and reload.');
        const signedIn = await verifyProfile(page, api, false);
        if (!first) first = signedIn;
        else if (step.endsWith('B')) check(signedIn.account !== first.account, 'Account B must be distinct.');
        else check(signedIn.account === first.account && signedIn.workspace === first.workspace,
            'Account A or its workspace changed on return.');

        // A second document gives Back a real signed-in history entry to revisit.
        await load(page.goto(site.href + '?validation=history', { waitUntil: 'domcontentloaded' }));
        const restored = await verifyProfile(page, api, true);
        check(signedIn.account === restored.account && signedIn.workspace === restored.workspace,
            'Reload changed the active account or workspace.');
        report('Checking sign-out, storage cleanup, browser Back and reload.');
        const [logout] = await Promise.all([
            post('logout', 30_000),
            page.getByRole('button', { name: 'Sign out', exact: true }).click(),
        ]);
        check(logout.status() === 204, 'Logout was rejected.');
        await assertSignedOut(page, api, true);
        await page.goBack({ waitUntil: 'domcontentloaded' });
        check(page.url() === site.href, 'Back did not revisit the previous document.');
        await assertSignedOut(page, api);
        await load(page.reload({ waitUntil: 'domcontentloaded' }));
        await assertSignedOut(page, api);
        if (step !== 'returning account A') {
            report('Wait 61 seconds for the next prompt before signing in again.');
            await pause(61_000);
        }
    }
}

async function main() {
    let browser;
    let page;
    let site;
    let phase = 'checking staging configuration';
    try {
        site = await stagingSite(process.env);
        phase = 'starting headed Chromium';
        const { chromium } = await import('@playwright/test');
        browser = await chromium.launch({ headless: false });
        const context = await browser.newContext({ acceptDownloads: false, serviceWorkers: 'block' });
        page = await context.newPage();
        page.setDefaultTimeout(30_000);
        phase = 'opening the signed-out staging dashboard';
        await exerciseAuth(page, site, message => {
            phase = message;
            console.log(message);
        });
        console.log('PASS Hosted Google, Turnstile widget, session and logout checks passed.');
    } catch (error) {
        if (error instanceof Blocked) {
            console.error('BLOCKED ' + error.message);
            process.exitCode = 2;
        } else {
            // Playwright errors can include page text, paths or request details.
            const blocked = !browser || (phase.startsWith('Sign in manually') && error.name === 'TimeoutError');
            console.error((blocked ? 'BLOCKED ' : 'FAIL ') + (error instanceof CheckFailed ? error.message : phase));
            process.exitCode = blocked ? 2 : 1;
        }
    } finally {
        if (page && !page.isClosed() && new URL(page.url()).origin === site.origin) {
            // On a failed assertion, still try to end a live session through the UI.
            try {
                if (await profile(page).isVisible()) {
                    const button = page.getByRole('button', { name: 'Sign out', exact: true });
                    if (!await button.isVisible()) await profile(page).click({ timeout: 3000 });
                    await Promise.all([
                        page.waitForResponse(r => r.url() === new URL('api/cloud/auth/logout', site).href
                            && r.status() === 204, { timeout: 5000 }),
                        button.click({ timeout: 3000 }),
                    ]);
                }
            } catch {
                console.error('Could not confirm cleanup of the temporary server session.');
            }
        }
        await browser?.close().catch(() => {});
    }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) await main();
