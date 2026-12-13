import { useMutation, type MutationFunction, type UseMutationOptions } from '@tanstack/react-query';

import { privateQuerySignal } from '@/services/queryClient';

// React Query can resume a paused write or finish an optimistic update after a
// workspace switch. Never send it with the new cookie or run stale UI callbacks.
export function usePrivateMutation<TData, TError = Error, TVariables = void, TContext = unknown>(
    options: UseMutationOptions<TData, TError, TVariables, TContext> & {
        mutationFn: MutationFunction<TData, TVariables>;
    },
) {
    const scope = privateQuerySignal();
    const { mutationFn, onSuccess, onError, onSettled } = options;
    return useMutation<TData, TError, TVariables, TContext>({
        ...options,
        mutationFn: async (...args) => {
            scope.throwIfAborted();
            const result = await mutationFn(...args);
            scope.throwIfAborted();
            return result;
        },
        onSuccess: (...args) => {
            if (!scope.aborted) return onSuccess?.(...args);
        },
        onError: (...args) => {
            if (!scope.aborted) return onError?.(...args);
        },
        onSettled: (...args) => {
            if (!scope.aborted) return onSettled?.(...args);
        },
    });
}
