import { useEffect, useRef } from 'react';
import { useQuery } from '@tanstack/react-query';

import { useAuth } from '@/features/auth/useAuth';
import { pipelineRunsApi, type ModelAdvice } from '@/services/pipelineRunsApi';
import type { LlmProviderCanaryResponse, LlmProviderStatusResponse } from '@/types/api';

interface Props {
    providerStatus?: LlmProviderStatusResponse;
    canaryResult?: LlmProviderCanaryResponse;
}

const HOUR = 60 * 60 * 1000;
const reasonLabels = {
    higher_version: 'Higher version number',
    same_family: 'Same family',
    alternative: 'Other candidate',
};
const taskLabels = { review: 'Match review', extraction: 'Job extraction', resume: 'Resume generation' };

function nvidiaFailures({ providerStatus, canaryResult }: Props) {
    const checks = new Map<string, { status: string; checkedAt: string }>();
    const circuits = new Set<string>();
    for (const provider of providerStatus?.providers ?? []) {
        if (provider.provider !== 'nvidia') continue;
        if (provider.circuit_open) circuits.add(provider.model);
        if (provider.last_canary_status) {
            checks.set(provider.model, {
                status: provider.last_canary_status, checkedAt: provider.last_canary_checked_at ?? '',
            });
        }
    }
    for (const check of canaryResult?.results ?? []) {
        if (check.provider !== 'nvidia') continue;
        const current = checks.get(check.model);
        if (current?.checkedAt && check.checked_at && Date.parse(current.checkedAt) > Date.parse(check.checked_at)) continue;
        checks.set(check.model, { status: check.status, checkedAt: check.checked_at ?? '' });
    }
    const failed = [...checks].filter(([, check]) => check.status === 'failed');
    return {
        models: new Set([...circuits, ...failed.map(([model]) => model)]),
        // Stable across health polls. A new failed canary or opened circuit warrants one more read.
        key: [...circuits, ...failed.map(([model, check]) => model + ':' + check.checkedAt)].sort().join('|'),
    };
}

function ModelOptions({ advice, failed, current }: Readonly<{
    advice: ModelAdvice;
    failed: boolean;
    current: boolean;
}>) {
    const missing = current && advice.listed === false;
    // Only put validated identifiers in the command an administrator might paste into a shell.
    if (!Object.keys(taskLabels).includes(advice.task)) return null;
    const options = advice.candidates.filter(candidate =>
        /^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}\/[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$/.test(candidate.model)
        && (!advice.enabled || failed || missing || candidate.reason === 'higher_version'));
    if (advice.enabled && !failed && !missing && !options.length) return null;
    const status = !advice.enabled ? 'Disabled'
        : missing ? 'Not listed in the catalog' : failed ? 'Provider check failed' : 'Higher version listed';
    return (
        <li className="min-w-0 break-words border-l-2 border-rule pl-3">
            <p className="font-medium text-ink">{taskLabels[advice.task]} · {advice.model}</p>
            <p className={advice.enabled && (missing || failed) ? 'text-warn' : 'text-ink-muted'}>{status}</p>
            {options.length === 0 && <p>No catalog alternatives found for this model.</p>}
            {options.map(candidate => (
                <details key={candidate.model} className="mt-1">
                    <summary className="cursor-pointer text-ink-soft">
                        {candidate.model} · {reasonLabels[candidate.reason]}
                    </summary>
                    <code className="mt-1 block select-all break-all bg-surface-sunk p-2 text-ink">
                        {`uv run python -m scripts.validate_staging --live nvidia --task ${advice.task} --candidate ${candidate.model}`}
                    </code>
                </details>
            ))}
        </li>
    );
}

function Catalog(props: Readonly<Props>) {
    const failures = nvidiaFailures(props);
    const previous = useRef('');
    const { data, isError, refetch } = useQuery({
        queryKey: ['llm-provider-alternatives'],
        queryFn: async ({ signal }) => (await pipelineRunsApi.getLlmProviderAlternatives(signal)).data,
        staleTime: HOUR,
        gcTime: HOUR,
        // Poll short-lived failure signals. The server caches the external catalog for an hour.
        refetchInterval: 120_000,
        retry: false,
    });
    useEffect(() => {
        if (failures.key && previous.current !== failures.key) void refetch({ cancelRefetch: false });
        previous.current = failures.key;
    }, [failures.key, refetch]);

    if (isError || data?.status === 'unavailable') {
        return <p className="mt-3 text-[12px] text-warn">NVIDIA catalog unavailable. Model availability is unknown.</p>;
    }
    if (!data?.models?.length) return null;
    const current = data.status === 'current';
    const active = data.models.filter(row => row.enabled && (
        row.recently_unavailable || failures.models.has(row.model) || (current && row.listed === false)
        || (current && row.candidates.some(candidate => candidate.reason === 'higher_version'))
    ));
    const disabled = data.models.filter(row => !row.enabled);
    if (current && !active.length && !disabled.length) return null;
    const renderModel = (advice: ModelAdvice) => (
        <ModelOptions key={advice.task + ':' + advice.model} advice={advice}
            failed={Boolean(advice.recently_unavailable) || failures.models.has(advice.model)} current={current} />
    );
    return (
        <section aria-label="NVIDIA model alternatives" className="mt-3 border-t border-rule pt-3 text-[12px] leading-5 text-ink-muted">
            <h5 className="font-medium text-ink">NVIDIA model alternatives</h5>
            {!current && <p className="text-warn">Cached catalog. Current availability is unknown.</p>}
            {data.checked_at && <p>Catalog checked {new Date(data.checked_at).toLocaleString()}</p>}
            <p>Compatibility is unverified. Expand a candidate for a staging test command. Routing stays unchanged.</p>
            {active.length > 0 && <ul className="mt-2 grid gap-2">{active.map(renderModel)}</ul>}
            {disabled.length > 0 && (
                <details className="mt-2">
                    <summary className="cursor-pointer text-ink-soft">Disabled models ({disabled.length})</summary>
                    <ul className="mt-2 grid gap-2">{disabled.map(renderModel)}</ul>
                </details>
            )}
        </section>
    );
}

export function NvidiaModelAlternatives(props: Readonly<Props>) {
    const { user, isReady } = useAuth();
    const localBypass = !user && !import.meta.env.PROD && !import.meta.env.VITE_GOOGLE_CLIENT_ID
        && String(import.meta.env.VITE_AUTH_REQUIRED ?? '').toLowerCase() !== 'true';
    if (!isReady || !(localBypass || user?.is_platform_admin)) return null;
    return <Catalog {...props} />;
}
