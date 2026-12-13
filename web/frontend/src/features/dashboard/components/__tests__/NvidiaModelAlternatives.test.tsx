import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { NvidiaModelAlternatives } from '../NvidiaModelAlternatives';
import type { CatalogReport, ModelAdvice } from '@/services/pipelineRunsApi';
import type { LlmProviderRuntimeStatus } from '@/types/api';

const get = vi.hoisted(() => vi.fn());
const auth = vi.hoisted(() => vi.fn());
vi.mock('@/services/api', () => ({ apiClient: { get } }));
vi.mock('@/features/auth/useAuth', () => ({ useAuth: auth }));

const advice: ModelAdvice = {
    task: 'review', model: 'nvidia/nemotron-3-super', enabled: true, listed: true,
    candidates: [
        { model: 'nvidia/nemotron-4-super', reason: 'higher_version' },
        { model: 'nvidia/nemotron-3-nano', reason: 'same_family' },
        { model: 'nvidia/nemotron-3-ultra', reason: 'alternative' },
    ],
};
const provider: LlmProviderRuntimeStatus = {
    name: 'primary', provider: 'nvidia', model: advice.model, base_url: '', structured_output_mode: 'json',
    timeout_seconds: 5, max_input_tokens: 2048, rate_limit_max_wait_seconds: 10,
    fallback_on_rate_limit: true, configured: true, circuit_open: false, circuit_failure_count: 0,
};
const report: CatalogReport = {
    status: 'current', checked_at: '2026-11-28T10:00:00Z', models: [advice],
};

function mount() {
    const client = new QueryClient();
    const view = (row = provider, status?: string) => (
        <QueryClientProvider client={client}>
            <NvidiaModelAlternatives
                providerStatus={{ success: true, count: 1, providers: [row] }}
                canaryResult={status ? { success: true, count: 1, results: [
                    { ...row, status, elapsed_ms: 100, retryable: false, checked_at: '2026-11-28T10:13:00Z' },
                ] } : undefined}
            />
        </QueryClientProvider>
    );
    const { rerender } = render(view());
    return (row = provider, status?: string) => rerender(view(row, status));
}

describe('NVIDIA catalog recommendations', () => {
    beforeEach(() => {
        get.mockReset().mockResolvedValue({ data: report });
        auth.mockReturnValue({ isReady: true, user: { is_platform_admin: true } });
    });

    it('never fetches for a member or reveals cached models after admin access is lost', async () => {
        auth.mockReturnValue({ isReady: true, user: { is_platform_admin: false } });
        const update = mount();
        expect(get).not.toHaveBeenCalled();
        auth.mockReturnValue({ isReady: true, user: { is_platform_admin: true } });
        update();
        await screen.findByText('Higher version listed');
        auth.mockReturnValue({ isReady: true, user: { is_platform_admin: false } });
        update();
        expect(screen.queryByText(/nvidia\//i)).not.toBeInTheDocument();
        expect(get).toHaveBeenCalledTimes(1);
    });

    it('suggests only higher versions for healthy models without changing routing', async () => {
        const update = mount();
        const summary = await screen.findByText('nvidia/nemotron-4-super · Higher version number');
        expect(get).toHaveBeenCalledWith('/pipeline-runs/llm-evaluations/providers/alternatives', {
            signal: expect.any(AbortSignal),
        });
        expect(screen.queryByText(/Same family/)).not.toBeInTheDocument();
        expect(screen.getByText(/Compatibility is unverified/)).toBeVisible();
        fireEvent.click(summary);
        expect(screen.getByText(
            'uv run python -m scripts.validate_staging --live nvidia --task review --candidate nvidia/nemotron-4-super',
        )).toBeVisible();
        update({ ...provider, provider: 'other', circuit_open: true }, 'failed');
        expect(get).toHaveBeenCalledTimes(1);
    });

    it('refreshes once per new failure and lets a later successful health poll clear the advice', async () => {
        const update = mount();
        await screen.findByText('Higher version listed');
        update({ ...provider, circuit_open: true });
        await waitFor(() => expect(get).toHaveBeenCalledTimes(2));
        expect(screen.getByText(/Same family/)).toBeVisible();
        update({ ...provider, circuit_open: true, circuit_retry_after_seconds: 30 });
        expect(get).toHaveBeenCalledTimes(2);
        update(provider, 'failed');
        await waitFor(() => expect(get).toHaveBeenCalledTimes(3));
        expect(screen.getByText(/Other candidate/)).toBeVisible();
        update({ ...provider, last_canary_status: 'succeeded', last_canary_checked_at: '2026-11-28T10:14:00Z' }, 'failed');
        expect(screen.queryByText(/Same family/)).not.toBeInTheDocument();
    });

    it('shows a recently rejected resume model even while it remains listed', async () => {
        get.mockResolvedValueOnce({ data: { ...report, models: [
            { ...advice, task: 'resume', recently_unavailable: true },
        ] } });
        mount();
        expect(await screen.findByText('Provider check failed')).toBeVisible();
        expect(screen.getByText(/Same family/)).toBeVisible();
        expect(screen.queryByText('Not listed in the catalog')).not.toBeInTheDocument();
    });

    it('shows alternatives for missing models and leaves disabled routes collapsed', async () => {
        get.mockResolvedValueOnce({ data: { ...report, models: [
            { ...advice, task: 'extraction', listed: false },
            { ...advice, task: 'resume', enabled: false, listed: false },
        ] } });
        mount();
        expect(await screen.findByText('Not listed in the catalog')).toBeVisible();
        const disabled = screen.getByText('Disabled models (1)');
        expect(disabled.closest('details')).not.toHaveAttribute('open');
        fireEvent.click(disabled);
        expect(screen.getByText('Disabled')).toBeVisible();
        expect(screen.queryByText('Provider check failed')).not.toBeInTheDocument();
        expect(screen.getByText(/--task extraction --candidate nvidia\/nemotron-3-nano/)).toBeInTheDocument();
        expect(screen.getByText(/--task resume --candidate nvidia\/nemotron-3-nano/)).toBeInTheDocument();
    });

    it('labels stale data and never asserts that a model has disappeared based on it', async () => {
        get.mockResolvedValueOnce({ data: { ...report, status: 'stale', models: [{ ...advice, listed: false }] } });
        mount();
        expect(await screen.findByText(/Cached catalog/)).toBeVisible();
        expect(screen.queryByText('Not listed in the catalog')).not.toBeInTheDocument();
    });

    it('never inserts malformed identifiers into the suggested shell command', async () => {
        get.mockResolvedValueOnce({ data: { ...report, models: [{ ...advice, listed: false, candidates: [
            { model: 'nvidia/bad model', reason: 'alternative' },
        ] }] } });
        mount();
        expect(await screen.findByText(/No catalog alternatives/)).toBeVisible();
        expect(screen.queryByText(/--candidate/)).not.toBeInTheDocument();
    });

    it('reports catalog outages without automatic retries or fallback recommendations', async () => {
        get.mockRejectedValueOnce(new Error('service offline'));
        mount();
        expect(await screen.findByText(/NVIDIA catalog unavailable/)).toBeVisible();
        expect(screen.queryByText(/--candidate/)).not.toBeInTheDocument();
        expect(get).toHaveBeenCalledTimes(1);
    });
});
