import { QueryClient } from '@tanstack/react-query';

let privateQueryScope = JSON.stringify([null, null]);
let scopeController = new AbortController();

export function setPrivateQueryScope(ownerId: string | null, tenantId: string | null): void {
    const next = JSON.stringify([ownerId, tenantId]);
    if (next === privateQueryScope) return;
    privateQueryScope = next;
    clearPrivateQueryCache();
}

function createPrivateQueryClient(): QueryClient {
    return new QueryClient({
        defaultOptions: {
            queries: {
                refetchOnWindowFocus: false,
                retry: 1,
            },
        },
    });
}

export let queryClient = createPrivateQueryClient();

export function privateQuerySignal(): AbortSignal {
    return scopeController.signal;
}

export function clearPrivateQueryCache(): void {
    // A pending mutation can still call setQueryData after clear(). Retire the
    // entire client so callbacks only ever write to their original workspace.
    scopeController.abort();
    queryClient.clear();
    scopeController = new AbortController();
    queryClient = createPrivateQueryClient();
}
