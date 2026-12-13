import { useCallback, useEffect, useSyncExternalStore } from 'react';

import {
    API_AUTH_FAILURE_EVENT, mayHaveBrowserSession, readRequestedTenantId, setApiSession, setVerifiedTenantId,
} from '@/services/api';
import { cloudAuthApi } from '@/services/cloudAuthApi';
import { clearPrivateQueryCache, setPrivateQueryScope } from '@/services/queryClient';
import type { CloudTenant } from '@/types/api';
import { deleteOwnerResumes, setResumeOwnerContext } from '@/utils/indexedDB';
import { clearTurnstileVerification } from '@/utils/turnstile';

export interface AuthUser {
    id?: string;
    email: string;
    name: string;
    picture?: string;
    is_platform_admin?: boolean;
    data_expires_at?: string | null;
    session_expires_at?: number | null;
}

interface AuthState {
    user: AuthUser | null;
    token: string | null;
    tenants: CloudTenant[];
    selected_tenant_id: string | null;
    expires_at?: number | null;
    is_ready: boolean;
    restore_error: string | null;
    login_revision?: number;
}

interface UseAuthResult {
    user: AuthUser | null;
    token: string | null;
    tenants?: CloudTenant[];
    selectedTenantId?: string | null;
    loginRevision?: number;
    isReady: boolean;
    restoreError: string | null;
    login: (
        user: AuthUser, tokenOrTenants: string | CloudTenant[],
        memberships?: CloudTenant[], selectedTenantId?: string | null,
    ) => void;
    logout: () => void;
    retrySession: () => void;
    expiresAt?: number | null;
}

const STORAGE_KEY = 'jobscout_auth';
const SESSION_EVENT_KEY = 'jobscout_session_event';
const SIGNED_OUT = 'signed-out';
const MAX_TIMER_DELAY = 2_147_483_647;
const TOKEN_REFRESH_SKEW_MS = 60_000;
const FALLBACK_TOKEN_TTL_MS = 55 * 60 * 1000;
const BOOTSTRAP_RETRY_DELAY_MS = 15_000;
const REFRESH_RETRY_DELAY_MS = 15_000;
const MAX_BOOTSTRAP_RETRIES = 2;
const RESTORE_SESSION_ERROR =
    'We could not restore your session. Please try again or sign out.';
const EMPTY_AUTH_STATE: AuthState = {
    user: null,
    token: null,
    tenants: [],
    selected_tenant_id: null,
    expires_at: null,
    is_ready: true,
    restore_error: null,
};

let authState: AuthState | null = null;
let refreshTimer: ReturnType<typeof setTimeout> | null = null;
let expiryTimer: ReturnType<typeof setTimeout> | null = null;
let bootstrapRetryTimer: ReturnType<typeof setTimeout> | null = null;
let refreshInFlight: Promise<void> | null = null;
let bootstrapInFlight: Promise<void> | null = null;
let cookieBootstrapInFlight: Promise<void> | null = null;
let hasBootstrappedStoredSession = false;
let hasAttemptedCookieBootstrap = false;
let bootstrapRetryCount = 0;
let authVersion = 0;
const listeners = new Set<() => void>();

function hostedAuthRequired(): boolean {
    return import.meta.env.PROD
        || String(import.meta.env.VITE_AUTH_REQUIRED ?? '').toLowerCase() === 'true';
}

function decodeBase64Url(value: string): string {
    const normalized = value.replace(/-/g, '+').replace(/_/g, '/');
    const padded = normalized.padEnd(Math.ceil(normalized.length / 4) * 4, '=');
    return atob(padded);
}

function decodeTokenExpiry(token: string): number {
    try {
        const [, payload] = token.split('.');
        if (!payload) {
            return Date.now() + FALLBACK_TOKEN_TTL_MS;
        }

        const claims = JSON.parse(decodeBase64Url(payload)) as { exp?: unknown };
        if (typeof claims.exp === 'number') {
            return claims.exp * 1000;
        }
        if (typeof claims.exp === 'string' && /^\d+$/.test(claims.exp)) {
            return Number(claims.exp) * 1000;
        }
    } catch {
        // Fall back to a conservative default when the token is opaque.
    }

    return Date.now() + FALLBACK_TOKEN_TTL_MS;
}

function selectVerifiedTenant(
    tenants: CloudTenant[], user: AuthUser, suggested?: string | null,
): string | null {
    const previous = getAuthState();
    const sameUser = previous.user && (user.id ?? user.email) === (previous.user.id ?? previous.user.email);
    const requestedTenantId = readRequestedTenantId(!previous.user || Boolean(sameUser && !previous.selected_tenant_id));
    const selected =
        tenants.find((tenant) => tenant.id.toLowerCase() === requestedTenantId)
        ?? tenants.find((tenant) => sameUser && tenant.id === previous.selected_tenant_id)
        ?? tenants.find((tenant) => tenant.id === suggested)
        ?? tenants.find((tenant) => tenant.is_default)
        ?? tenants[0]
        ?? null;
    return selected?.id ?? null;
}

function createAuthState(
    user: AuthUser,
    token: string | null,
    expiresAt: number | null = null,
    isReady = true,
    tenants: CloudTenant[] = [],
    selectedTenantId?: string | null,
): AuthState {
    const dataExpiry = user.data_expires_at ? Date.parse(user.data_expires_at) : null;
    const sessionExpiry = user.session_expires_at != null ? user.session_expires_at * 1000 : null;
    const providedExpiry = token ? expiresAt ?? decodeTokenExpiry(token) : expiresAt;
    const expiryCandidates = [providedExpiry, dataExpiry, sessionExpiry].filter(
        (value): value is number => typeof value === 'number' && Number.isFinite(value)
    );
    return {
        user,
        token,
        tenants,
        selected_tenant_id: selectVerifiedTenant(tenants, user, selectedTenantId),
        expires_at: expiryCandidates.length > 0 ? Math.min(...expiryCandidates) : null,
        is_ready: isReady,
        restore_error: null,
    };
}

function emitChange(): void {
    listeners.forEach((listener) => listener());
}

function clearRefreshTimer(): void {
    if (refreshTimer) {
        clearTimeout(refreshTimer);
        refreshTimer = null;
    }
}

function clearExpiryTimer(): void {
    if (expiryTimer) {
        clearTimeout(expiryTimer);
        expiryTimer = null;
    }
}

function clearOwnerClientState(ownerId?: string): void {
    if (ownerId) {
        void deleteOwnerResumes(ownerId).catch(() => undefined);
    }
    try {
        localStorage.removeItem('jobscout_show_hidden');
        localStorage.removeItem('jobscout_llm_ordering');
    } catch {
        // A blocked storage API must not interrupt sign-out.
    }
    clearTurnstileVerification();
}

function clearBootstrapRetryTimer(): void {
    if (bootstrapRetryTimer) {
        clearTimeout(bootstrapRetryTimer);
        bootstrapRetryTimer = null;
    }
}

function getAuthState(): AuthState {
    authState ??= loadStoredAuth();
    return authState;
}

function persistAuthState(next: AuthState): void {
    try {
        if (import.meta.env.PROD || !next.user || !next.token) {
            localStorage.removeItem(STORAGE_KEY);
            return;
        }
        localStorage.setItem(STORAGE_KEY, JSON.stringify({
            user: next.user, token: next.token, expires_at: next.expires_at,
        }));
    } catch {
        // Retain the active session in memory if storage is unavailable.
    }
}

function signalSessionChange(signedOut: boolean): void {
    if (!hostedAuthRequired()) return;
    try {
        localStorage.setItem(SESSION_EVENT_KEY, signedOut ? SIGNED_OUT : crypto.randomUUID());
    } catch {
        // Storage may be disabled. This tab still clears all private state.
    }
}

function advanceSession(): void {
    authVersion += 1;
    refreshInFlight = null;
    bootstrapInFlight = null;
    cookieBootstrapInFlight = null;
}

function applyAuthState(next: AuthState, explicitLogin = false): void {
    const previous = getAuthState();
    const identityChanged = (previous.user?.id ?? previous.user?.email)
        !== (next.user?.id ?? next.user?.email);
    const tenantChanged = previous.selected_tenant_id !== next.selected_tenant_id;
    const privilegesChanged = Boolean(previous.user?.is_platform_admin) !== Boolean(next.user?.is_platform_admin)
        || previous.tenants.find((t) => t.id === previous.selected_tenant_id)?.role
            !== next.tenants.find((t) => t.id === next.selected_tenant_id)?.role;
    setApiSession(next.token, explicitLogin || identityChanged || tenantChanged || privilegesChanged);
    setVerifiedTenantId(next.selected_tenant_id);
    if (identityChanged) {
        clearOwnerClientState(previous.user?.id);
    }
    // setPrivateQueryScope rotates automatically when the owner ID or tenant changes.
    if (previous.user?.id === next.user?.id && !tenantChanged
        && (explicitLogin || identityChanged || privilegesChanged)) {
        clearPrivateQueryCache();
    }
    setResumeOwnerContext(next.user?.id ?? null);
    setPrivateQueryScope(next.user?.id ?? null, next.selected_tenant_id);
    clearBootstrapRetryTimer();
    bootstrapRetryCount = 0;
    authState = {
        ...next,
        login_revision: explicitLogin ? authVersion + 1 : previous.login_revision,
    };
    advanceSession();
    persistAuthState(next);
    if (explicitLogin) signalSessionChange(false);
    scheduleTokenRefresh();
    emitChange();
}

function updateAuthReadiness(isReady: boolean): void {
    const currentAuth = getAuthState();
    if (currentAuth.is_ready === isReady) {
        return;
    }
    authState = { ...currentAuth, is_ready: isReady };
    persistAuthState(authState);
    emitChange();
}

function clearAuthState(fromAnotherTab = false): void {
    const previous = getAuthState();
    clearRefreshTimer();
    clearExpiryTimer();
    clearBootstrapRetryTimer();
    bootstrapRetryCount = 0;
    hasAttemptedCookieBootstrap = true;
    authState = { ...EMPTY_AUTH_STATE };
    setApiSession(null, true);
    setVerifiedTenantId(null, !fromAnotherTab);
    advanceSession();
    if (!fromAnotherTab) persistAuthState(authState);
    if (!previous.user?.id && !previous.selected_tenant_id) clearPrivateQueryCache();
    setPrivateQueryScope(null, null);
    setResumeOwnerContext(null);
    clearOwnerClientState(previous.user?.id);
    emitChange();
}

function handleAuthFailure(): void {
    clearAuthState();
}

function handleSessionChange(event: StorageEvent): void {
    if (event.key !== SESSION_EVENT_KEY) return;
    // Another tab now owns the browser cookie. Do not erase its new token or tenant.
    clearAuthState(true);
}

function subscribe(listener: () => void): () => void {
    listeners.add(listener);
    if (listeners.size === 1 && hostedAuthRequired() && typeof window !== 'undefined') {
        window.addEventListener(API_AUTH_FAILURE_EVENT, handleAuthFailure);
        window.addEventListener('storage', handleSessionChange);
    }
    return () => {
        listeners.delete(listener);
        if (listeners.size === 0 && typeof window !== 'undefined') {
            window.removeEventListener(API_AUTH_FAILURE_EVENT, handleAuthFailure);
            window.removeEventListener('storage', handleSessionChange);
        }
    };
}

function getSnapshot(): AuthState {
    return getAuthState();
}

function loadStoredAuth(): AuthState {
    const empty = { ...EMPTY_AUTH_STATE, is_ready: !hostedAuthRequired() };
    try {
        if (hostedAuthRequired() && localStorage.getItem(SESSION_EVENT_KEY) === SIGNED_OUT) {
            hasAttemptedCookieBootstrap = true;
            setApiSession(null, true);
            return EMPTY_AUTH_STATE;
        }
        if (import.meta.env.PROD) return empty;
        const raw = localStorage.getItem(STORAGE_KEY);
        if (!raw) return empty;
        const parsed = JSON.parse(raw) as AuthState;
        if (!parsed.token || typeof parsed.token !== 'string' || !parsed.user) {
            localStorage.removeItem(STORAGE_KEY);
            return empty;
        }
        const expiresAt = typeof parsed.expires_at === 'number'
            ? parsed.expires_at : decodeTokenExpiry(parsed.token);
        if (expiresAt <= Date.now()) {
            localStorage.removeItem(STORAGE_KEY);
            return empty;
        }
        setApiSession(parsed.token, true);
        return {
            user: parsed.user,
            token: parsed.token,
            tenants: [],
            selected_tenant_id: null,
            expires_at: expiresAt,
            is_ready: false,
            restore_error: null,
        };
    } catch {
        return empty;
    }
}

function getErrorStatus(error: unknown): number | null {
    if (typeof error !== 'object' || error === null) {
        return null;
    }

    const status = (error as { status?: unknown }).status;
    if (typeof status === 'number') {
        return status;
    }

    const response = (error as { response?: { status?: unknown } }).response;
    return typeof response?.status === 'number' ? response.status : null;
}

function isAuthFailure(error: unknown): boolean {
    const status = getErrorStatus(error);
    return status === 401 || status === 403;
}

function isCurrentSession(expectedVersion: number, expectedToken: string): boolean {
    const currentAuth = getAuthState();
    return authVersion === expectedVersion && currentAuth.token === expectedToken;
}

function scheduleBootstrapRetry(expectedVersion: number, expectedToken: string): void {
    clearBootstrapRetryTimer();
    bootstrapRetryTimer = setTimeout(() => {
        if (!isCurrentSession(expectedVersion, expectedToken)) {
            return;
        }
        hasBootstrappedStoredSession = false;
        void bootstrapStoredSession();
    }, BOOTSTRAP_RETRY_DELAY_MS);
}

function setRestoreErrorState(): void {
    const currentAuth = getAuthState();
    authState = {
        ...currentAuth,
        is_ready: true,
        restore_error: RESTORE_SESSION_ERROR,
    };
    emitChange();
}

async function refreshAuthSession(): Promise<void> {
    const currentAuth = getAuthState();
    if (!currentAuth.token) {
        return;
    }
    if (refreshInFlight) {
        return refreshInFlight;
    }

    const expectedVersion = authVersion;
    const expectedToken = currentAuth.token;
    refreshInFlight = (async () => {
        try {
            const response = await cloudAuthApi.refreshSession();
            if (!isCurrentSession(expectedVersion, expectedToken)) {
                return;
            }
            const accessToken = response.data.access_token;
            if (!accessToken && !hostedAuthRequired()) {
                return;
            }
            if (currentAuth.user?.id && currentAuth.user.id !== response.data.user.id) {
                clearAuthState();
                return;
            }
            const tenants = hostedAuthRequired() && !response.data.tenants?.length
                ? (await cloudAuthApi.listTenants(accessToken ?? null)).data
                : response.data.tenants ?? currentAuth.tenants;
            if (!isCurrentSession(expectedVersion, expectedToken)) return;
            applyAuthState(
                createAuthState(
                    {
                        id: response.data.user.id,
                        email: response.data.user.email,
                        name: response.data.user.name,
                        picture: response.data.user.picture ?? undefined,
                        is_platform_admin: response.data.user.is_platform_admin,
                        data_expires_at: response.data.user.data_expires_at ?? currentAuth.user?.data_expires_at,
                        session_expires_at: response.data.user.session_expires_at ?? currentAuth.user?.session_expires_at,
                    },
                    accessToken ?? null,
                    accessToken ? null : currentAuth.expires_at ?? null,
                    true,
                    tenants,
                    response.data.selected_tenant_id,
                )
            );
        } catch (error) {
            if (!isCurrentSession(expectedVersion, expectedToken)) {
                return;
            }

            if (isAuthFailure(error) || !currentAuth.expires_at || currentAuth.expires_at <= Date.now()) {
                clearAuthState();
                return;
            }

            scheduleTokenRefresh(
                Math.min(
                    REFRESH_RETRY_DELAY_MS,
                    Math.max(1_000, currentAuth.expires_at - Date.now() - 1_000)
                )
            );
        } finally {
            if (authVersion === expectedVersion) refreshInFlight = null;
        }
    })();

    return refreshInFlight;
}

function scheduleTokenRefresh(delayOverrideMs?: number): void {
    clearRefreshTimer();
    const currentAuth = getAuthState();
    scheduleSessionExpiry();
    if (!currentAuth.is_ready || !currentAuth.token || !currentAuth.expires_at) {
        return;
    }

    // A short-lived replacement or a hard session deadline may already be inside
    // the refresh window. Never spin on immediate requests until the deadline.
    const remainingMs = currentAuth.expires_at - Date.now();
    if (remainingMs <= 0) return;
    const refreshDelay = delayOverrideMs ?? (
        remainingMs > TOKEN_REFRESH_SKEW_MS
            ? remainingMs - TOKEN_REFRESH_SKEW_MS
            : Math.min(REFRESH_RETRY_DELAY_MS, remainingMs)
    );
    refreshTimer = refreshDelay > MAX_TIMER_DELAY
        ? setTimeout(scheduleTokenRefresh, MAX_TIMER_DELAY)
        : setTimeout(() => { void refreshAuthSession(); }, refreshDelay);
}

function scheduleSessionExpiry(): void {
    clearExpiryTimer();
    const expiresAt = getAuthState().expires_at;
    if (expiresAt == null) return;
    const delay = expiresAt - Date.now();
    if (delay <= 0) {
        clearAuthState();
        return;
    }
    expiryTimer = delay > MAX_TIMER_DELAY
        ? setTimeout(scheduleSessionExpiry, MAX_TIMER_DELAY)
        : setTimeout(clearAuthState, delay);
}

async function bootstrapStoredSession(): Promise<void> {
    const currentAuth = getAuthState();
    if (!currentAuth.token || hasBootstrappedStoredSession) {
        return;
    }
    if (bootstrapInFlight) {
        return bootstrapInFlight;
    }

    const expectedVersion = authVersion;
    const expectedToken = currentAuth.token;
    hasBootstrappedStoredSession = true;
    bootstrapInFlight = (async () => {
        try {
            const response = await cloudAuthApi.getCurrentUser();
            if (!isCurrentSession(expectedVersion, expectedToken)) {
                return;
            }
            if (currentAuth.user?.id && currentAuth.user.id !== response.data.id) {
                clearAuthState();
                return;
            }
            const tenants = hostedAuthRequired()
                ? (await cloudAuthApi.listTenants()).data
                : currentAuth.tenants;
            if (!isCurrentSession(expectedVersion, expectedToken)) return;
            applyAuthState(
                createAuthState(
                    {
                        id: response.data.id,
                        email: response.data.email,
                        name: response.data.name,
                        picture: response.data.picture ?? undefined,
                        is_platform_admin: response.data.is_platform_admin,
                        data_expires_at: response.data.data_expires_at,
                        session_expires_at: response.data.session_expires_at,
                    },
                    expectedToken,
                    currentAuth.expires_at ?? null,
                    true,
                    tenants,
                )
            );
        } catch (error) {
            if (!isCurrentSession(expectedVersion, expectedToken)) {
                return;
            }

            if (isAuthFailure(error) || !currentAuth.expires_at || currentAuth.expires_at <= Date.now()) {
                clearAuthState();
                return;
            }

            updateAuthReadiness(false);
            bootstrapRetryCount += 1;
            if (bootstrapRetryCount >= MAX_BOOTSTRAP_RETRIES) {
                setRestoreErrorState();
                return;
            }
            scheduleBootstrapRetry(expectedVersion, expectedToken);
        } finally {
            if (authVersion === expectedVersion) bootstrapInFlight = null;
        }
    })();

    return bootstrapInFlight;
}

async function bootstrapCookieSession(): Promise<void> {
    const currentAuth = getAuthState();
    if (
        !hostedAuthRequired()
        || currentAuth.user
        || currentAuth.token
        || cookieBootstrapInFlight
        || hasAttemptedCookieBootstrap
    ) {
        return cookieBootstrapInFlight ?? Promise.resolve();
    }
    hasAttemptedCookieBootstrap = true;
    if (!mayHaveBrowserSession()) {
        clearAuthState();
        return;
    }
    const expectedVersion = authVersion;
    cookieBootstrapInFlight = (async () => {
        try {
            const userResponse = await cloudAuthApi.getCurrentUser();
            if (authVersion !== expectedVersion) return;
            const tenantsResponse = await cloudAuthApi.listTenants();
            if (authVersion !== expectedVersion) {
                return;
            }
            applyAuthState(
                createAuthState(
                    {
                        id: userResponse.data.id,
                        email: userResponse.data.email,
                        name: userResponse.data.name,
                        picture: userResponse.data.picture ?? undefined,
                        is_platform_admin: userResponse.data.is_platform_admin,
                        data_expires_at: userResponse.data.data_expires_at,
                        session_expires_at: userResponse.data.session_expires_at,
                    },
                    null,
                    null,
                    true,
                    tenantsResponse.data
                )
            );
        } catch (error) {
            if (authVersion !== expectedVersion) return;
            if (isAuthFailure(error)) clearAuthState();
            else setRestoreErrorState();
        } finally {
            if (authVersion === expectedVersion) cookieBootstrapInFlight = null;
        }
    })();
    return cookieBootstrapInFlight;
}

export function useAuth(): UseAuthResult {
    const auth = useSyncExternalStore(subscribe, getSnapshot, getSnapshot);

    const login = useCallback((
        user: AuthUser, tokenOrTenants: string | CloudTenant[],
        memberships: CloudTenant[] = [], selectedTenantId?: string | null,
    ) => {
        hasBootstrappedStoredSession = hostedAuthRequired();
        const token = typeof tokenOrTenants === 'string' ? tokenOrTenants : null;
        const tenants = Array.isArray(tokenOrTenants) ? tokenOrTenants : memberships;
        applyAuthState(createAuthState(user, token, null, true, tenants, selectedTenantId), true);
    }, []);

    const logout = useCallback(() => {
        hasBootstrappedStoredSession = false;
        hasAttemptedCookieBootstrap = true;
        signalSessionChange(true);
        try {
            void cloudAuthApi.logout?.()?.catch(() => undefined);
        } finally {
            clearAuthState();
        }
    }, []);

    const retrySession = useCallback(() => {
        const currentAuth = getAuthState();
        advanceSession();
        if (!currentAuth.token) {
            hasAttemptedCookieBootstrap = false;
            updateAuthReadiness(false);
            void bootstrapCookieSession();
            return;
        }
        clearBootstrapRetryTimer();
        bootstrapRetryCount = 0;
        hasBootstrappedStoredSession = false;
        clearRefreshTimer();
        authState = {
            ...currentAuth,
            is_ready: false,
            restore_error: null,
        };
        emitChange();
        void bootstrapStoredSession();
    }, []);

    useEffect(() => {
        scheduleTokenRefresh();
        void bootstrapStoredSession();
        void bootstrapCookieSession();
    }, []);

    return {
        user: auth.user,
        token: auth.token,
        tenants: auth.tenants,
        selectedTenantId: auth.selected_tenant_id,
        loginRevision: auth.login_revision,
        isReady: auth.is_ready,
        restoreError: auth.restore_error,
        expiresAt: auth.expires_at ?? null,
        login,
        logout,
        retrySession,
    };
}

export function __resetAuthForTests(): void {
    clearRefreshTimer();
    clearExpiryTimer();
    clearBootstrapRetryTimer();
    refreshInFlight = null;
    bootstrapInFlight = null;
    cookieBootstrapInFlight = null;
    hasBootstrappedStoredSession = false;
    hasAttemptedCookieBootstrap = false;
    bootstrapRetryCount = 0;
    authVersion = 0;
    authState = null;
    setApiSession(undefined, true);
    setVerifiedTenantId(null, false);
}
