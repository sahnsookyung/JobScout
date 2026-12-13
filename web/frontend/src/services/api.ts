import axios, { type AxiosError } from 'axios';

import { withAppBasePath } from '@/config/publicPath';
import type { ApiErrorResponse, ApiFieldError } from '@/types/api';
import { readFreshTurnstileToken, requestTurnstileReset } from '@/utils/turnstile';

const TENANT_STORAGE_KEY = 'jobscout_tenant_id';
const AUTH_STORAGE_KEY = 'jobscout_auth';
const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const CSRF_COOKIE_NAME = '__Host-jobscout_csrf';
const MUTATION_METHODS = new Set(['post', 'put', 'patch', 'delete']);
const TERMINAL_AUTH_FAILURE_CODES = new Set([
    'cloud.auth.account_disabled',
    'cloud.auth.account_deleting',
    'cloud.auth.access_closed',
    'cloud.auth.access_revoked',
]);

let verifiedTenantId: string | null = null;
let sessionToken: string | null | undefined;
let sessionScope = 0;
let credentialVersion = 0;
const requestSessions = new WeakMap<object, { scope: number; credentials: number }>();

export const API_AUTH_FAILURE_EVENT = 'jobscout:auth-failure';

export const apiClient = axios.create({
    baseURL: import.meta.env.VITE_API_URL || withAppBasePath('/api'),
    timeout: 30000,
    withCredentials: true,
    headers: {
        'Content-Type': 'application/json',
    },
});

function safeLocalStorageGet(key: string): string | null {
    if (globalThis.window === undefined) {
        return null;
    }

    try {
        return globalThis.localStorage.getItem(key);
    } catch {
        return null;
    }
}

function safeLocalStorageSet(key: string, value: string): void {
    if (globalThis.window === undefined) {
        return;
    }

    try {
        globalThis.localStorage.setItem(key, value);
    } catch {
        // Storage may be unavailable in privacy-restricted browser contexts.
    }
}

function safeLocalStorageRemove(key: string): void {
    if (globalThis.window === undefined) {
        return;
    }

    try {
        globalThis.localStorage.removeItem(key);
    } catch {
        // Storage may be unavailable in privacy-restricted browser contexts.
    }
}

function normalizedTenantId(value: string | null): string | null {
    const candidate = value?.trim();
    return candidate && UUID_PATTERN.test(candidate) ? candidate.toLowerCase() : null;
}

export function readRequestedTenantId(includeStored = true): string | null {
    if (globalThis.window === undefined) {
        return null;
    }

    const search = globalThis.window?.location?.search ?? globalThis.location?.search ?? '';
    return normalizedTenantId(
        new URLSearchParams(search).get('tenant_id')
    ) ?? (includeStored ? normalizedTenantId(safeLocalStorageGet(TENANT_STORAGE_KEY)) : null);
}

export function setVerifiedTenantId(tenantId: string | null, persist = true): void {
    const next = normalizedTenantId(tenantId);
    if (next !== verifiedTenantId) sessionScope += 1;
    verifiedTenantId = next;
    if (!persist) return;
    if (verifiedTenantId) {
        safeLocalStorageSet(TENANT_STORAGE_KEY, verifiedTenantId);
    } else {
        safeLocalStorageRemove(TENANT_STORAGE_KEY);
    }
}

/** Bind requests to the session in this tab, independent of other tabs' storage. */
export function setApiSession(token: string | null | undefined, newScope: boolean): void {
    if (newScope) sessionScope += 1;
    credentialVersion += 1;
    sessionToken = token;
}

function readCsrfCookie(): string | null {
    if (globalThis.document === undefined) {
        return null;
    }
    const prefix = `${CSRF_COOKIE_NAME}=`;
    try {
        const cookie = globalThis.document.cookie
            .split(';')
            .map((part) => part.trim())
            .find((part) => part.startsWith(prefix));
        return cookie ? decodeURIComponent(cookie.slice(prefix.length)) : null;
    } catch {
        return null;
    }
}

export function mayHaveBrowserSession(): boolean {
    // The same-origin hosted server sets a readable CSRF cookie alongside
    // every HttpOnly session. Its presence is only a hint to query /me.
    if (!import.meta.env.PROD || typeof window === 'undefined') return true;
    const base = new URL(apiClient.defaults.baseURL ?? '/api', window.location.href);
    return base.origin !== window.location.origin || Boolean(readCsrfCookie());
}

function isProductionLike(): boolean {
    return import.meta.env.PROD;
}

function hostedAuthRequired(): boolean {
    return isProductionLike()
        || String(import.meta.env.VITE_AUTH_REQUIRED ?? '').toLowerCase() === 'true';
}

function emitHostedAuthFailure(error: NormalizedApiError): void {
    const authCode = error.originalError.response?.headers?.['x-jobscout-auth-code'];
    const terminalForbidden = error.status === 403
        && typeof authCode === 'string'
        && TERMINAL_AUTH_FAILURE_CODES.has(authCode);
    if (!hostedAuthRequired() || (error.status !== 401 && !terminalForbidden)) {
        return;
    }
    if (globalThis.window === undefined || typeof globalThis.CustomEvent !== 'function') {
        return;
    }

    globalThis.window.dispatchEvent(
        new CustomEvent(API_AUTH_FAILURE_EVENT, {
            detail: {
                code: terminalForbidden ? authCode : error.code,
                status: error.status,
            },
        })
    );
}

apiClient.interceptors.request.use(
    (config) => {
        requestSessions.set(config, { scope: sessionScope, credentials: credentialVersion });
        const authRequest = config.url?.startsWith('/cloud/auth/');
        const googleLogin = config.url?.startsWith('/cloud/auth/google/');
        const storedToken = sessionToken === undefined ? readStoredToken() : sessionToken;
        if (storedToken && !googleLogin && config.headers?.Authorization == null) {
            config.headers = config.headers ?? {};
            config.headers.Authorization = `Bearer ${storedToken}`;
        }
        const tenantId = verifiedTenantId ?? (hostedAuthRequired() ? null : readRequestedTenantId());
        if (tenantId && !authRequest) {
            if (!verifiedTenantId && !hostedAuthRequired()) {
                safeLocalStorageSet(TENANT_STORAGE_KEY, tenantId);
            }
            config.headers = config.headers ?? {};
            config.headers['X-Tenant-Id'] = tenantId;
        }
        const method = config.method?.toLowerCase() ?? 'get';
        if (MUTATION_METHODS.has(method)) {
            const csrfToken = readCsrfCookie();
            if (csrfToken) {
                config.headers = config.headers ?? {};
                config.headers['X-CSRF-Token'] = csrfToken;
            }
        }
        if (MUTATION_METHODS.has(method)) {
            const turnstileToken = readFreshTurnstileToken();
            if (turnstileToken) {
                config.headers = config.headers ?? {};
                config.headers['X-Turnstile-Token'] = turnstileToken;
            }
        }
        if (!isProductionLike()) {
            console.log(`[API] ${config.method?.toUpperCase()} ${config.url}`);
        }
        return config;
    },
    (error) => { throw error; },
    // Read credentials before logout or a tenant switch can change them.
    { synchronous: true }
);

export class NormalizedApiError extends Error {
    status?: number;
    code: string;
    detail?: string;
    fields?: ApiFieldError[];
    originalError: AxiosError;
    retryable?: boolean;
    retry_after_seconds?: number;
    failure_class?: string;
    warnings?: string[];

    constructor(args: ApiErrorResponse & {
        status?: number;
        originalError: AxiosError;
    }) {
        super(args.message);
        this.name = 'NormalizedApiError';
        this.status = args.status;
        this.code = args.code;
        this.detail = args.detail;
        this.fields = args.fields;
        this.originalError = args.originalError;
        this.retryable = typeof args.retryable === 'boolean' ? args.retryable : undefined;
        this.failure_class = typeof args.failure_class === 'string' ? args.failure_class : undefined;
        this.warnings = Array.isArray(args.warnings)
            ? args.warnings.filter((message) => typeof message === 'string') : undefined;
        const delay = Number(args.retry_after_seconds ?? args.originalError.response?.headers?.['retry-after']);
        this.retry_after_seconds = delay > 0 && Number.isFinite(delay) ? Math.ceil(delay) : undefined;
    }
}

function isRecord(value: unknown): value is Record<string, unknown> {
    return typeof value === 'object' && value !== null;
}

function toSafeString(value: unknown, fallback: string): string {
    return typeof value === 'string' ? value : fallback;
}

function extractValidationFields(detail: unknown): ApiFieldError[] | undefined {
    if (!Array.isArray(detail)) {
        return undefined;
    }
    const fields = detail
        .filter(isRecord)
        .map((entry) => ({
            path: Array.isArray(entry['loc']) ? entry['loc'].map(String) : [],
            code: toSafeString(entry['type'], 'validation_error'),
            message: toSafeString(entry['msg'], 'Invalid value'),
        }));
    return fields.length > 0 ? fields : undefined;
}

function normalizeApiError(error: AxiosError): NormalizedApiError {
    const status = error.response?.status;
    const payload = error.response?.data;
    const data = isRecord(payload) && isRecord(payload.detail) && !Array.isArray(payload.detail)
        ? { ...payload, ...payload.detail } : payload;
    const fallbackCode = status ? `common.http.${status}` : 'common.network.request_failed';

    if (isRecord(data) && typeof data['code'] === 'string' && typeof data['message'] === 'string') {
        const apiError = data as unknown as ApiErrorResponse;
        return new NormalizedApiError({
            message: apiError.message,
            code: apiError.code,
            status,
            detail: typeof apiError.detail === 'string' ? apiError.detail : undefined,
            fields: apiError.fields,
            retryable: apiError.retryable,
            retry_after_seconds: apiError.retry_after_seconds,
            warnings: apiError.warnings,
            failure_class: apiError.failure_class,
            originalError: error,
        });
    }

    if (isRecord(data)) {
        const detail = data['detail'] ?? data['error'];
        if (typeof detail === 'string') {
            return new NormalizedApiError({
                message: detail,
                code: fallbackCode,
                status,
                originalError: error,
            });
        }

        const fields = extractValidationFields(detail);
        if (fields) {
            return new NormalizedApiError({
                message: fields.map((field) => field.message).join('; '),
                code: 'common.validation.invalid_request',
                status,
                fields,
                originalError: error,
            });
        }
    }

    return new NormalizedApiError({
        message: error.message,
        code: fallbackCode,
        status,
        originalError: error,
    });
}

apiClient.interceptors.response.use(
    (response) => {
        const captured = requestSessions.get(response.config);
        if (captured && captured.scope !== sessionScope) {
            throw new DOMException('The active session changed.', 'AbortError');
        }
        return response;
    },
    (error: AxiosError) => {
        const captured = error.config && requestSessions.get(error.config);
        if (captured && captured.scope !== sessionScope) {
            return Promise.reject(new DOMException('The active session changed.', 'AbortError'));
        }
        const normalised = normalizeApiError(error);
        // Auth requests handle their own failures against their expected session.
        if (!error.config?.url?.startsWith('/cloud/auth/')
            && (!captured || captured.credentials === credentialVersion)) {
            emitHostedAuthFailure(normalised);
        }
        if (
            normalised.status === 403
            && /turnstile verification/i.test(`${normalised.message} ${normalised.detail ?? ''}`)
        ) {
            requestTurnstileReset();
        }
        if (!isProductionLike()) {
            console.error(`[API Error] ${normalised.status ?? 'network'}: ${normalised.message}`);
        }
        return Promise.reject(normalised);
    }
);
function readStoredToken(): string | null {
    if (isProductionLike() || globalThis.window === undefined) {
        return null;
    }

    try {
        const raw = globalThis.localStorage.getItem(AUTH_STORAGE_KEY);
        if (!raw) {
            return null;
        }

        const parsed = JSON.parse(raw) as { token?: unknown; expires_at?: number };
        if (parsed.expires_at != null && parsed.expires_at <= Date.now()) return null;
        return typeof parsed.token === 'string' && parsed.token.length > 0
            ? parsed.token
            : null;
    } catch {
        return null;
    }
}
