import type { AxiosResponse } from 'axios';

import { apiClient } from './api';
import type { CloudAuthExchangeResponse, CloudTenant, CloudUser } from '@/types/api';

export interface GoogleCredentialExchangeRequest {
    credential: string;
    nonce: string;
}

export interface GoogleLoginNonceResponse {
    nonce: string;
    expires_at: number;
}

let logoutInFlight: Promise<AxiosResponse<void>> | null = null;
let sessionWrite: Promise<unknown> | null = null;

// The browser applies Set-Cookie even when the caller discards a stale result.
// Send credential exchanges, rotations and logout in the user's original order.
function writeSession<T>(send: () => Promise<T>): Promise<T> {
    const request = sessionWrite ? sessionWrite.then(send, send) : send();
    sessionWrite = request;
    const done = () => {
        if (sessionWrite === request) sessionWrite = null;
    };
    void request.then(done, done);
    return request;
}

function clearCompletedLogout(request: Promise<AxiosResponse<void>>): void {
    if (logoutInFlight === request) {
        logoutInFlight = null;
    }
}

export const cloudAuthApi = {
    createGoogleLoginNonce: () =>
        apiClient.get<GoogleLoginNonceResponse>('/cloud/auth/google/nonce'),

    exchangeGoogleCredential: (credential: string, nonce: string) =>
        writeSession(() => apiClient.post<CloudAuthExchangeResponse>('/cloud/auth/google/exchange', {
            credential,
            nonce,
        } satisfies GoogleCredentialExchangeRequest)),

    getCurrentUser: () =>
        apiClient.get<CloudUser>('/cloud/auth/me'),

    refreshSession: () =>
        writeSession(() => apiClient.post<CloudAuthExchangeResponse>('/cloud/auth/refresh')),

    logout: () => {
        if (logoutInFlight && sessionWrite === logoutInFlight) {
            return logoutInFlight;
        }
        const request = writeSession(() => apiClient.post<void>('/cloud/auth/logout'));
        logoutInFlight = request;
        void request.then(
            () => clearCompletedLogout(request),
            () => clearCompletedLogout(request)
        );
        return request;
    },

    listTenants: (accessToken?: string | null) =>
        accessToken !== undefined
            ? apiClient.get<CloudTenant[]>('/cloud/auth/tenants', {
                // Explicit null denotes a switch to cookie auth after token rotation.
                headers: { Authorization: accessToken ? `Bearer ${accessToken}` : false },
            })
            : apiClient.get<CloudTenant[]>('/cloud/auth/tenants'),
};
