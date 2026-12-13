import { act, renderHook } from '@testing-library/react';
import { QueryClientProvider } from '@tanstack/react-query';
import { afterEach, expect, it, vi } from 'vitest';

import { clearPrivateQueryCache, queryClient, setPrivateQueryScope } from '@/services/queryClient';
import { usePrivateMutation } from '../usePrivateMutation';

afterEach(() => {
    setPrivateQueryScope(null, null);
    clearPrivateQueryCache();
});

it.each(['preparing', 'sending'])('abandons a save when switching tenants while %s', async (stage) => {
    setPrivateQueryScope('alice', 'first');
    const original = queryClient;
    let resume!: () => void;
    let started!: () => void;
    const ready = new Promise<void>((resolve) => { started = resolve; });
    const paused = new Promise<void>((resolve) => { resume = resolve; });
    const send = vi.fn(async () => {
        started();
        await paused;
        return 'private response';
    });
    const notify = vi.fn();
    const { result, unmount } = renderHook(() => usePrivateMutation({
        onMutate: async () => {
            if (stage === 'preparing') {
                started();
                await paused;
            }
        },
        mutationFn: send,
        onSuccess: notify,
        onError: notify,
        onSettled: notify,
    }), {
        wrapper: ({ children }) => <QueryClientProvider client={original}>{children}</QueryClientProvider>,
    });

    await act(async () => {
        const saving = result.current.mutateAsync();
        await ready;
        setPrivateQueryScope('alice', 'second');
        unmount();
        resume();
        await expect(saving).rejects.toMatchObject({ name: 'AbortError' });
    });
    expect(send).toHaveBeenCalledTimes(stage === 'preparing' ? 0 : 1);
    expect(notify).not.toHaveBeenCalled();
});
