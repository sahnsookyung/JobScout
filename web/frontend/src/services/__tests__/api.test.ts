/**
 * Tests for API client
 * Covers: api.ts
 */

import { getMockHandlers, createMockError, testErrorInterceptor } from './api.test.utils';

// Mock axios with interceptors support - must be before apiClient import
vi.mock('axios', () => {
    const mockRequestHandlers: any[] = [];
    const mockResponseHandlers: any[] = [];

    const create = vi.fn().mockImplementation((config) => {
        const instance = {
            defaults: config,
            interceptors: {
                request: {
                    use: vi.fn((fulfilled, rejected) => {
                        mockRequestHandlers.push({ fulfilled, rejected });
                        return mockRequestHandlers.length - 1;
                    }),
                    eject: vi.fn(),
                    get handlers() {
                        return mockRequestHandlers;
                    },
                },
                response: {
                    use: vi.fn((fulfilled, rejected) => {
                        mockResponseHandlers.push({ fulfilled, rejected });
                        return mockResponseHandlers.length - 1;
                    }),
                    eject: vi.fn(),
                    get handlers() {
                        return mockResponseHandlers;
                    },
                },
            },
        };
        return instance;
    });

    const defaultInstance = create({
        baseURL: '/api',
        timeout: 30000,
        headers: {
            'Content-Type': 'application/json',
        },
    });

    defaultInstance.create = create;

    Object.defineProperty(defaultInstance, '__mockRequestHandlers', {
        get: () => mockRequestHandlers,
    });
    Object.defineProperty(defaultInstance, '__mockResponseHandlers', {
        get: () => mockResponseHandlers,
    });

    return {
        default: defaultInstance,
        AxiosError: class AxiosError extends Error {},
        create,
    };
});

import { API_AUTH_FAILURE_EVENT, apiClient, readRequestedTenantId, setApiSession, setVerifiedTenantId } from '../api';
import {
    hasTurnstileVerification,
    storeTurnstileVerification,
    TURNSTILE_RESET_EVENT,
} from '@/utils/turnstile';

describe('apiClient', () => {
    const originalWindow = globalThis.window;
    const originalLocalStorage = globalThis.localStorage;

    beforeEach(() => {
        vi.unstubAllEnvs();
        vi.clearAllMocks();
        sessionStorage.clear();
        setApiSession(undefined, true);
        setVerifiedTenantId(null);
        Object.defineProperty(globalThis, 'window', {
            value: originalWindow,
            configurable: true,
        });
        Object.defineProperty(globalThis, 'localStorage', {
            value: originalLocalStorage,
            configurable: true,
        });
    });

    describe('configuration', () => {
        it('should have correct baseURL', () => {
            expect(apiClient.defaults.baseURL).toBe('/api');
        });

        it('should have correct timeout', () => {
            expect(apiClient.defaults.timeout).toBe(30000);
        });

        it('should have correct Content-Type header', () => {
            expect(apiClient.defaults.headers?.['Content-Type']).toBe(
                'application/json'
            );
        });
    });

    describe('request interceptor', () => {
        it('should log request', () => {
            const consoleSpy = vi.spyOn(console, 'log').mockImplementation(() => {});
            const mockConfig = { method: 'get', url: '/test', headers: {} };

            const { requestHandler } = getMockHandlers();
            requestHandler.fulfilled(mockConfig);

            expect(consoleSpy).toHaveBeenCalledWith('[API] GET /test');
            consoleSpy.mockRestore();
        });

        it('should attach bearer token when auth is stored', () => {
            Object.defineProperty(globalThis, 'localStorage', {
                value: {
                    getItem: vi.fn(() =>
                        JSON.stringify({
                            user: { email: 'user@example.com', name: 'User' },
                            token: 'test-session-token',
                        })
                    ),
                },
                configurable: true,
            });
            const mockConfig = {
                method: 'get',
                url: '/test',
                headers: {} as Record<string, string>,
            };

            const { requestHandler } = getMockHandlers();
            const result = requestHandler.fulfilled(mockConfig);

            expect(result.headers.Authorization).toBe('Bearer test-session-token');
        });

        it('should attach and persist tenant id from the notification URL', () => {
            const setItem = vi.fn();
            Object.defineProperty(globalThis, 'window', {
                value: {
                    location: {
                        search: '?tier=all&tenant_id=00000000-0000-4000-8000-000000000201',
                    },
                },
                configurable: true,
            });
            Object.defineProperty(globalThis, 'localStorage', {
                value: {
                    getItem: vi.fn(() => null),
                    setItem,
                },
                configurable: true,
            });
            const mockConfig = {
                method: 'get',
                url: '/matches',
                headers: {} as Record<string, string>,
            };

            const { requestHandler } = getMockHandlers();
            const result = requestHandler.fulfilled(mockConfig);

            expect(result.headers['X-Tenant-Id']).toBe(
                '00000000-0000-4000-8000-000000000201'
            );
            expect(setItem).toHaveBeenCalledWith(
                'jobscout_tenant_id',
                '00000000-0000-4000-8000-000000000201'
            );
        });

        it('should attach stored tenant id when the URL has no tenant id', () => {
            Object.defineProperty(globalThis, 'window', {
                value: { location: { search: '?tier=all' } },
                configurable: true,
            });
            Object.defineProperty(globalThis, 'localStorage', {
                value: {
                    getItem: vi.fn((key: string) =>
                        key === 'jobscout_tenant_id'
                            ? '00000000-0000-4000-8000-000000000202'
                            : null
                    ),
                    setItem: vi.fn(),
                },
                configurable: true,
            });
            const mockConfig = {
                method: 'get',
                url: '/matches',
                headers: {} as Record<string, string>,
            };

            const { requestHandler } = getMockHandlers();
            const result = requestHandler.fulfilled(mockConfig);

            expect(result.headers['X-Tenant-Id']).toBe(
                '00000000-0000-4000-8000-000000000202'
            );
        });

        it('should attach verified tenant id and csrf token to mutation requests', () => {
            const getItem = vi.fn(() => null);
            Object.defineProperty(globalThis, 'localStorage', {
                value: {
                    getItem,
                    setItem: vi.fn(),
                    removeItem: vi.fn(),
                },
                configurable: true,
            });
            Object.defineProperty(globalThis.document, 'cookie', {
                value: 'theme=dark; __Host-jobscout_csrf=csrf-token-123',
                configurable: true,
            });
            setVerifiedTenantId('00000000-0000-4000-8000-000000000203');
            const mockConfig = {
                method: 'post',
                url: '/matches',
                headers: {} as Record<string, string>,
            };

            const { requestHandler } = getMockHandlers();
            const result = requestHandler.fulfilled(mockConfig);

            expect(result.headers['X-Tenant-Id']).toBe(
                '00000000-0000-4000-8000-000000000203'
            );
            expect(result.headers['X-CSRF-Token']).toBe('csrf-token-123');
            expect(getItem).toHaveBeenCalledWith('jobscout_auth');
        });

        it('sends progress polls with the verified tenant header on the status route', () => {
            setVerifiedTenantId('00000000-0000-4000-8000-000000000204');
            const mockConfig = {
                method: 'get',
                url: '/pipeline/status/task-1',
                headers: {} as Record<string, string>,
            };

            const { requestHandler } = getMockHandlers();
            const result = requestHandler.fulfilled(mockConfig);

            expect(result.headers['X-Tenant-Id']).toBe('00000000-0000-4000-8000-000000000204');
            expect(result.url).toBe('/pipeline/status/task-1');
        });

        it('should omit csrf headers on mutation requests when the cookie is absent', () => {
            Object.defineProperty(globalThis.document, 'cookie', {
                value: 'theme=dark',
                configurable: true,
            });
            const mockConfig = {
                method: 'delete',
                url: '/matches/hidden',
                headers: {} as Record<string, string>,
            };

            const { requestHandler } = getMockHandlers();
            const result = requestHandler.fulfilled(mockConfig);

            expect(result.headers['X-CSRF-Token']).toBeUndefined();
        });

        it.each([
            '/pipeline/retry-resume',
            '/matches/match-1/llm-evaluations/evaluation-1/retry',
            '/pipeline-runs/run-1/requeue',
        ])('should attach a fresh Turnstile token to mutation %s', (url) => {
            storeTurnstileVerification('turnstile-token');
            const mockConfig = {
                method: 'post',
                url,
                headers: {} as Record<string, string>,
            };

            const { requestHandler } = getMockHandlers();
            const result = requestHandler.fulfilled(mockConfig);

            expect(result.headers['X-Turnstile-Token']).toBe('turnstile-token');
        });

        it('should not attach an expired Turnstile token', () => {
            storeTurnstileVerification('expired-token', Date.now() - 5 * 60 * 1000);
            const mockConfig = {
                method: 'post',
                url: '/pipeline/run-matching',
                headers: {} as Record<string, string>,
            };

            const { requestHandler } = getMockHandlers();
            const result = requestHandler.fulfilled(mockConfig);

            expect(result.headers['X-Turnstile-Token']).toBeUndefined();
        });

        it('should remove persisted tenant id when clearing verified tenant state', () => {
            const removeItem = vi.fn();
            Object.defineProperty(globalThis, 'localStorage', {
                value: {
                    setItem: vi.fn(),
                    removeItem,
                },
                configurable: true,
            });

            setVerifiedTenantId('00000000-0000-4000-8000-000000000204');
            setVerifiedTenantId(null);

            expect(removeItem).toHaveBeenCalledWith('jobscout_tenant_id');
        });

        it('should not persist tenant ids when window storage is unavailable', () => {
            const setItem = vi.fn();
            Object.defineProperty(globalThis, 'window', {
                value: undefined,
                configurable: true,
            });
            Object.defineProperty(globalThis, 'localStorage', {
                value: { setItem },
                configurable: true,
            });

            setVerifiedTenantId('00000000-0000-4000-8000-000000000205');

            expect(setItem).not.toHaveBeenCalled();
        });

        it('should ignore invalid tenant ids from the URL and storage', () => {
            Object.defineProperty(globalThis, 'window', {
                value: { location: { search: '?tenant_id=not-a-uuid' } },
                configurable: true,
            });
            Object.defineProperty(globalThis, 'localStorage', {
                value: {
                    getItem: vi.fn(() => 'also-not-a-uuid'),
                },
                configurable: true,
            });

            expect(readRequestedTenantId()).toBeNull();
        });

        it.each([
            '10000000-0000-0000-0000-000000000001',
            '0192E451-257A-7F4D-B1BF-0068253613C4',
        ])('sends the verified PostgreSQL workspace ID %s', (id) => {
            vi.stubEnv('VITE_AUTH_REQUIRED', 'true');
            setVerifiedTenantId(id);
            const { requestHandler } = getMockHandlers();
            const request = requestHandler.fulfilled({ url: '/matches', headers: {} });
            expect(request.headers['X-Tenant-Id']).toBe(id.toLowerCase());
        });

        it('should skip token lookup when window is unavailable', () => {
            const getItem = vi.fn();
            Object.defineProperty(globalThis, 'window', {
                value: undefined,
                configurable: true,
            });
            Object.defineProperty(globalThis, 'localStorage', {
                value: { getItem },
                configurable: true,
            });
            const mockConfig = {
                method: 'get',
                url: '/test',
                headers: {} as Record<string, string>,
            };

            const { requestHandler } = getMockHandlers();
            const result = requestHandler.fulfilled(mockConfig);

            expect(getItem).not.toHaveBeenCalled();
            expect(result.headers.Authorization).toBeUndefined();
        });

        it('should not attach authorization when no stored auth exists', () => {
            Object.defineProperty(globalThis, 'localStorage', {
                value: {
                    getItem: vi.fn(() => null),
                },
                configurable: true,
            });
            const mockConfig = {
                method: 'get',
                url: '/test',
                headers: {} as Record<string, string>,
            };

            const { requestHandler } = getMockHandlers();
            const result = requestHandler.fulfilled(mockConfig);

            expect(result.headers.Authorization).toBeUndefined();
        });

        it('should create headers when attaching a stored token to a bare config', () => {
            Object.defineProperty(globalThis, 'localStorage', {
                value: {
                    getItem: vi.fn(() =>
                        JSON.stringify({
                            token: 'test-session-token',
                        })
                    ),
                },
                configurable: true,
            });
            const mockConfig = {
                method: 'get',
                url: '/test',
            };

            const { requestHandler } = getMockHandlers();
            const result = requestHandler.fulfilled(mockConfig);

            expect(result.headers.Authorization).toBe('Bearer test-session-token');
        });

        it('should ignore stored auth entries without a string token', () => {
            Object.defineProperty(globalThis, 'localStorage', {
                value: {
                    getItem: vi.fn(() =>
                        JSON.stringify({
                            token: 42,
                        })
                    ),
                },
                configurable: true,
            });
            const mockConfig = {
                method: 'get',
                url: '/test',
                headers: {} as Record<string, string>,
            };

            const { requestHandler } = getMockHandlers();
            const result = requestHandler.fulfilled(mockConfig);

            expect(result.headers.Authorization).toBeUndefined();
        });

        it('should pass config through', () => {
            const mockConfig = { method: 'post', url: '/api', headers: {} };
            const { requestHandler } = getMockHandlers();
            const result = requestHandler.fulfilled(mockConfig);

            expect(result).toEqual(mockConfig);
        });

        it('throws before dispatch when synchronous credential setup fails', () => {
            const error = new Error('Request error');
            const { requestHandler } = getMockHandlers();

            expect(() => requestHandler.rejected(error)).toThrow(error);
        });

        it('only uses verified workspaces in hosted mode and never scopes the sign-in exchange', () => {
            vi.stubEnv('VITE_AUTH_REQUIRED', 'true');
            const tenant = '00000000-0000-4000-8000-000000000201';
            Object.defineProperty(globalThis, 'localStorage', {
                value: { getItem: (key: string) => key === 'jobscout_tenant_id' ? tenant : null },
                configurable: true,
            });
            const { requestHandler } = getMockHandlers();
            const request = (url: string) => requestHandler.fulfilled({ url, headers: {} }).headers;
            expect(request('/matches')['X-Tenant-Id']).toBeUndefined();
            setApiSession('older-token', true);
            setVerifiedTenantId(tenant);
            expect(request('/matches')).toMatchObject({ 'X-Tenant-Id': tenant, Authorization: 'Bearer older-token' });
            expect(request('/cloud/auth/google/exchange')).toEqual({});
            expect(request('/cloud/auth/google/nonce')).toEqual({});
            expect(request('/cloud/auth/logout')).toEqual({ Authorization: 'Bearer older-token' });
        });
    });

    describe('response interceptor', () => {
        it.each([true, false])('keeps source and model recovery details on nested = %s errors', async (nested) => {
            const payload = {
                code: 'source.rate_limited', message: 'Source is cooling down.', retryable: true,
                retry_after_seconds: 35, warnings: ['Only one board loaded.'], failure_class: 'rate_limited',
            };
            const error = createMockError({
                status: 429, message: 'Unhelpful error', data: nested ? { detail: payload } : payload,
            });
            const { responseHandler } = getMockHandlers();
            await expect(responseHandler.rejected(error)).rejects.toMatchObject(payload);
        });

        it('discards old workspace responses and delayed unauthorized errors after a new login', async () => {
            vi.stubEnv('VITE_AUTH_REQUIRED', 'true');
            const listener = vi.fn();
            window.addEventListener(API_AUTH_FAILURE_EVENT, listener);
            try {
                const { requestHandler, responseHandler } = getMockHandlers();
                const request = requestHandler.fulfilled({ headers: {}, url: '/matches' });
                setVerifiedTenantId('00000000-0000-4000-8000-000000000201');
                expect(() => responseHandler.fulfilled({ config: request })).toThrow('active session changed');
                const error = createMockError({ message: 'Unauthorized', status: 401 });
                error.config = requestHandler.fulfilled({ headers: {}, url: '/matches' });
                setApiSession('new-account', true);
                await expect(responseHandler.rejected(error)).rejects.toMatchObject({ name: 'AbortError' });
                expect(listener).not.toHaveBeenCalled();
            } finally {
                window.removeEventListener(API_AUTH_FAILURE_EVENT, listener);
            }
        });

        it('should pass through successful responses', () => {
            const mockResponse = {
                data: { success: true },
                status: 200,
                statusText: 'OK',
                headers: {},
                config: {},
            };

            const { responseHandler } = getMockHandlers();
            const result = responseHandler.fulfilled(mockResponse);

            expect(result).toBe(mockResponse);
        });

        it('should extract string detail from error', () => {
            const mockError = createMockError({
                message: 'Error',
                status: 400,
                data: { detail: 'Invalid input' },
            });
            return testErrorInterceptor(mockError, 'Invalid input', {
                code: 'common.http.400',
            });
        });

        it('should clear client verification when the backend rejects Turnstile', async () => {
            storeTurnstileVerification('rejected-token');
            const resetListener = vi.fn();
            window.addEventListener(TURNSTILE_RESET_EVENT, resetListener);
            const mockError = createMockError({
                message: 'Error',
                status: 403,
                data: { detail: 'Turnstile verification failed.' },
            });
            const { responseHandler } = getMockHandlers();

            await expect(responseHandler.rejected(mockError)).rejects.toMatchObject({
                status: 403,
            });

            expect(hasTurnstileVerification()).toBe(false);
            expect(resetListener).toHaveBeenCalledOnce();
            window.removeEventListener(TURNSTILE_RESET_EVENT, resetListener);
        });

        it('should extract legacy error field from error response', () => {
            const mockError = createMockError({
                message: 'Error',
                status: 500,
                data: { error: 'Server error' },
            });
            return testErrorInterceptor(mockError, 'Server error', {
                code: 'common.http.500',
            });
        });

        it('should preserve canonical ApiError bodies', () => {
            const mockError = createMockError({
                message: 'Error',
                status: 409,
                data: {
                    code: 'pipeline.match.already_running',
                    message: 'Matching pipeline is already running.',
                    detail: 'Only one active matching task is allowed per user.',
                },
            });
            return testErrorInterceptor(mockError, 'Matching pipeline is already running.', {
                code: 'pipeline.match.already_running',
                detail: 'Only one active matching task is allowed per user.',
            });
        });

        it('should handle FastAPI validation errors', () => {
            const mockError = createMockError({
                message: 'Validation error',
                status: 422,
                data: {
                    detail: [
                        {
                            loc: ['body', 'email'],
                            msg: 'required',
                            type: 'missing',
                        },
                    ],
                },
            });
            return testErrorInterceptor(mockError, 'required', {
                code: 'common.validation.invalid_request',
                fieldsLength: 1,
            });
        });

        it('should fall back to safe defaults for malformed validation fields', () => {
            const mockError = createMockError({
                message: 'Validation error',
                status: 422,
                data: {
                    detail: [
                        {
                            loc: 'body.email',
                            msg: 7,
                            type: false,
                        },
                    ],
                },
            });
            return testErrorInterceptor(mockError, 'Invalid value', {
                code: 'common.validation.invalid_request',
                fieldsLength: 1,
            });
        });

        it('should fall back to the original error when validation detail has no record entries', () => {
            const mockError = createMockError({
                message: 'Validation error',
                status: 422,
                data: {
                    detail: [null, 'body.email'],
                },
            });
            return testErrorInterceptor(mockError, 'Validation error', {
                code: 'common.http.422',
            });
        });

        it('should use original message when no detail', () => {
            const mockError = createMockError({
                message: 'Network error',
                status: 503,
                data: {},
            });
            return testErrorInterceptor(mockError, 'Network error', {
                code: 'common.http.503',
            });
        });

        it('should handle missing response', () => {
            const mockError = createMockError({
                message: 'Network Error',
            });
            return testErrorInterceptor(mockError, 'Network Error', {
                code: 'common.network.request_failed',
            });
        });

        it('should emit a hosted auth failure event for unauthorized responses', async () => {
            vi.stubEnv('VITE_AUTH_REQUIRED', 'true');
            const listener = vi.fn();
            const consoleSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
            window.addEventListener(API_AUTH_FAILURE_EVENT, listener);
            const mockError = createMockError({
                message: 'Unauthorized',
                status: 401,
                data: { error: 'Missing Authorization header.' },
            });

            const { responseHandler } = getMockHandlers();
            await expect(responseHandler.rejected(mockError)).rejects.toMatchObject({
                status: 401,
                code: 'common.http.401',
            });

            expect(listener).toHaveBeenCalledTimes(1);
            expect((listener.mock.calls[0]?.[0] as CustomEvent).detail).toEqual({
                code: 'common.http.401',
                status: 401,
            });
            window.removeEventListener(API_AUTH_FAILURE_EVENT, listener);
            consoleSpy.mockRestore();
        });

        it('should not emit a hosted auth failure event for forbidden responses', async () => {
            vi.stubEnv('VITE_AUTH_REQUIRED', 'true');
            const listener = vi.fn();
            const consoleSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
            window.addEventListener(API_AUTH_FAILURE_EVENT, listener);
            const mockError = createMockError({
                message: 'Forbidden',
                status: 403,
                data: { error: 'This operation requires tenant-admin access.' },
            });

            const { responseHandler } = getMockHandlers();
            await expect(responseHandler.rejected(mockError)).rejects.toMatchObject({
                status: 403,
                code: 'common.http.403',
            });

            expect(listener).not.toHaveBeenCalled();
            window.removeEventListener(API_AUTH_FAILURE_EVENT, listener);
            consoleSpy.mockRestore();
        });

        it.each([
            'cloud.auth.account_disabled',
            'cloud.auth.account_deleting',
            'cloud.auth.access_closed',
            'cloud.auth.access_revoked',
        ])('should emit a hosted auth failure event for terminal forbidden response %s', async (authCode) => {
            vi.stubEnv('VITE_AUTH_REQUIRED', 'true');
            const listener = vi.fn();
            const consoleSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
            window.addEventListener(API_AUTH_FAILURE_EVENT, listener);
            const mockError = createMockError({
                message: 'Forbidden',
                status: 403,
                data: { error: 'User account is disabled.' },
            });
            if (mockError.response) {
                mockError.response.headers = {
                    'x-jobscout-auth-code': authCode,
                };
            }

            const { responseHandler } = getMockHandlers();
            await expect(responseHandler.rejected(mockError)).rejects.toMatchObject({
                status: 403,
                code: 'common.http.403',
            });

            expect(listener).toHaveBeenCalledTimes(1);
            expect((listener.mock.calls[0]?.[0] as CustomEvent).detail).toEqual({
                code: authCode,
                status: 403,
            });
            window.removeEventListener(API_AUTH_FAILURE_EVENT, listener);
            consoleSpy.mockRestore();
        });
    });
});
