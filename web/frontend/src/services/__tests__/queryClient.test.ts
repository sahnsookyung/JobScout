import { MutationObserver } from '@tanstack/react-query';
import { afterEach, describe, expect, it } from 'vitest';

import {
    clearPrivateQueryCache,
    privateQuerySignal,
    queryClient,
    setPrivateQueryScope,
} from '../queryClient';

describe('private query cache', () => {
    afterEach(() => {
        setPrivateQueryScope(null, null);
        clearPrivateQueryCache();
    });

    it.each([
        ['owner-a', 'tenant-b'],
        ['owner-b', 'tenant-a'],
    ])('isolates a previous pending save from %s in %s', async (owner, tenant) => {
        setPrivateQueryScope('owner-a', 'tenant-a');
        const previous = queryClient;
        const signal = privateQuerySignal();
        const key = ['candidate-preferences'];
        let finish!: (value: string) => void;
        const pending = new Promise<string>((resolve) => { finish = resolve; });
        const observer = new MutationObserver(previous, {
            mutationFn: () => pending,
            onSuccess: (data) => { previous.setQueryData(key, data); },
        });
        const save = observer.mutate(undefined);

        setPrivateQueryScope(owner, tenant);
        queryClient.setQueryData(key, 'current');
        finish('previous');
        await save;

        expect(signal.aborted).toBe(true);
        expect(previous.getQueryData(key)).toBe('previous');
        expect(queryClient.getQueryData(key)).toBe('current');
    });

    it('retains the client for token refresh but resets it on logout or privilege changes', () => {
        setPrivateQueryScope('owner-a', 'tenant-a');
        const previous = queryClient;
        const signal = privateQuerySignal();
        setPrivateQueryScope('owner-a', 'tenant-a');
        expect(queryClient).toBe(previous);
        expect(signal.aborted).toBe(false);
        clearPrivateQueryCache();
        expect(signal.aborted).toBe(true);
        expect(queryClient).not.toBe(previous);
    });
});
