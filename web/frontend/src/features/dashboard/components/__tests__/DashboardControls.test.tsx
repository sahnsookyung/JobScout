import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { vi } from 'vitest';
import { toast } from 'sonner';

import { DashboardControls } from '../DashboardControls';
import { useAuth } from '@/features/auth/useAuth';
import { usePipeline } from '@/hooks/usePipeline';
import { usePolicy } from '@/hooks/usePolicy';
import { useStats } from '@/hooks/useStats';
import { pipelineApi } from '@/services/pipelineApi';
import { clearPrivateQueryCache } from '@/services/queryClient';

vi.mock('@/features/auth/useAuth');
vi.mock('@/hooks/usePipeline');
vi.mock('@/hooks/usePolicy');
vi.mock('@/hooks/useStats');
vi.mock('@/services/pipelineApi', () => ({
        pipelineApi: {
            getSources: vi.fn(),
            fetchSource: vi.fn(),
            processJobs: vi.fn(),
            getPipelineStatus: vi.fn(),
            getCloudIntegrations: vi.fn(),
            updateCloudIntegration: vi.fn(),
            deleteCloudIntegration: vi.fn(),
            syncCloudIntegration: vi.fn(),
            getUserAtsSources: vi.fn(),
            getUserAtsSourceHistory: vi.fn(),
            discoverAtsSources: vi.fn(),
            createUserAtsSource: vi.fn(),
            updateUserAtsSource: vi.fn(),
            deleteUserAtsSource: vi.fn(),
            syncUserAtsSource: vi.fn(),
        },
}));
vi.mock('sonner');
vi.mock('@shared/constants', () => ({
    RESUME_MAX_SIZE_MB: 2,
    RESUME_MAX_SIZE: 2 * 1024 * 1024,
    RESUME_INDEXEDDB_NAME: 'jobscout-resume',
    RESUME_MAX_AGE_DAYS: 30,
}));

vi.mock('@/utils/indexedDB', () => ({
    getResumeFilename: vi.fn().mockResolvedValue(null),
}));

const mockUsePipeline = usePipeline as ReturnType<typeof vi.fn>;
const mockUsePolicy = usePolicy as ReturnType<typeof vi.fn>;
const mockUseStats = useStats as ReturnType<typeof vi.fn>;
const mockUseAuth = useAuth as ReturnType<typeof vi.fn>;
const mockPipelineApi = pipelineApi as unknown as {
    getSources: ReturnType<typeof vi.fn>;
    fetchSource: ReturnType<typeof vi.fn>;
    processJobs: ReturnType<typeof vi.fn>;
    getPipelineStatus: ReturnType<typeof vi.fn>;
    getCloudIntegrations: ReturnType<typeof vi.fn>;
    updateCloudIntegration: ReturnType<typeof vi.fn>;
    deleteCloudIntegration: ReturnType<typeof vi.fn>;
    syncCloudIntegration: ReturnType<typeof vi.fn>;
    getUserAtsSources: ReturnType<typeof vi.fn>;
    getUserAtsSourceHistory: ReturnType<typeof vi.fn>;
    discoverAtsSources: ReturnType<typeof vi.fn>;
    createUserAtsSource: ReturnType<typeof vi.fn>;
    updateUserAtsSource: ReturnType<typeof vi.fn>;
    deleteUserAtsSource: ReturnType<typeof vi.fn>;
    syncUserAtsSource: ReturnType<typeof vi.fn>;
};

const createWrapper = () => {
    const queryClient = new QueryClient({
        defaultOptions: { queries: { retry: false } },
    });
    return ({ children }: { children: React.ReactNode }) => (
        <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    );
};

describe('DashboardControls', () => {
    const mockRunPipeline = vi.fn();
    const mockStopPipeline = vi.fn();
    const mockUploadResume = vi.fn();

    beforeEach(() => {
        vi.unstubAllEnvs();
        vi.clearAllMocks();

        mockUsePipeline.mockReturnValue({
            runPipeline: mockRunPipeline,
            stopPipeline: mockStopPipeline,
            isRunning: false,
            isStopping: false,
            status: null,
            uploadResume: mockUploadResume,
            isUploading: false,
            isPreparingResume: false,
            resumeProcessingStep: undefined,
        });

        mockUseStats.mockReturnValue({ data: null });
        mockUsePolicy.mockReturnValue({
            policy: { min_fit: 55, top_k: 50, min_jd_required_coverage: null },
            isLoading: false,
            updatePolicy: vi.fn(),
            applyPreset: vi.fn(),
        });
        mockUseAuth.mockReturnValue({
            user: {
                email: 'user@example.com',
                name: 'Example User',
            },
            token: null,
            tenants: [
                {
                    id: 'tenant-1',
                    name: 'Default Tenant',
                    role: 'owner',
                    is_default: true,
                },
            ],
            selectedTenantId: 'tenant-1',
            isReady: true,
            restoreError: null,
            login: vi.fn(),
            logout: vi.fn(),
            retrySession: vi.fn(),
        });

        mockPipelineApi.getSources.mockResolvedValue({
            data: {
                success: true,
                jobspy_url: 'https://jobspy.example',
                api_based_fetching: true,
                search_query: null,
                total_count: 3,
                filtered_count: 3,
                seed_websites: ['https://www.tokyodev.com/jobs'],
                sources: [
                    {
                        site_type: 'tokyodev',
                        display_name: 'TokyoDev',
                        seed_url: 'https://www.tokyodev.com/jobs',
                        description: 'English-friendly software roles in Japan.',
                        tags: ['japan', 'startup'],
                        search_keywords: ['tokyodev', 'japan', 'startup'],
                        fetch_mode: 'seed_website',
                        provider_name: 'Worker seed fetcher',
                        search_term: '',
                        location: null,
                        country: null,
                        results_wanted: 250,
                        hours_old: null,
                        options: { seniorities: ['junior'] },
                        api_health: null,
                        external_fetch_status: {
                            enabled: true,
                            configured: true,
                            status: 'configured',
                            provider: 'cloudflare_worker_seed',
                            last_attempt_at: null,
                            last_success_at: null,
                            next_eligible_at: null,
                            failure_class: null,
                            budget_remaining: 42,
                        },
                    },
                    {
                        site_type: 'indeed',
                        display_name: 'Indeed',
                        seed_url: 'https://www.indeed.com',
                        description: 'Broad job-board search through JobSpy.',
                        tags: ['job board'],
                        search_keywords: ['indeed', 'platform engineer'],
                        fetch_mode: 'jobspy_api',
                        provider_name: 'JobSpy',
                        search_term: 'platform engineer',
                        location: null,
                        country: null,
                        results_wanted: 3,
                        hours_old: null,
                        options: {},
                        api_health: {
                            available: true,
                            status: 'available',
                            endpoint: 'https://jobspy.example/health',
                            status_code: 200,
                            response_time_ms: 10,
                            error: null,
                        },
                    },
                    {
                        site_type: 'internal_feed',
                        display_name: 'Internal Feed',
                        seed_url: null,
                        description: 'Private source.',
                        tags: ['internal'],
                        search_keywords: ['internal', 'platform engineer'],
                        fetch_mode: 'custom_source',
                        provider_name: 'Custom source',
                        search_term: 'platform engineer',
                        location: null,
                        country: null,
                        results_wanted: 3,
                        hours_old: null,
                        options: {},
                        api_health: null,
                    },
                ],
            },
        });
        mockPipelineApi.getCloudIntegrations.mockResolvedValue({
            status: 200,
            data: [
                {
                    id: 'integration-1',
                    tenant_id: 'tenant-1',
                    provider: 'greenhouse',
                    display_name: 'HubSpot',
                    status: 'active',
                    sync_interval_minutes: 120,
                    config: {},
                    capabilities: ['list_jobs'],
                    validation_status: 'pending',
                    last_validated_at: null,
                    last_error: null,
                },
            ],
        });
        mockPipelineApi.updateCloudIntegration.mockResolvedValue({
            data: {
                id: 'integration-1',
                tenant_id: 'tenant-1',
                provider: 'greenhouse',
                display_name: 'HubSpot',
                status: 'disabled',
                sync_interval_minutes: 120,
                config: {},
                capabilities: ['list_jobs'],
                validation_status: 'pending',
                last_validated_at: null,
                last_error: null,
            },
        });
        mockPipelineApi.deleteCloudIntegration.mockResolvedValue({});
        mockPipelineApi.syncCloudIntegration.mockResolvedValue({
            data: {
                run_id: 'run-cloud-1',
                status: 'completed',
                jobs_seen: 3,
                jobs_imported: 1,
                jobs_deactivated: 0,
                provider: 'greenhouse',
                dedupe_fingerprint_count: 1,
            },
        });
        mockPipelineApi.getUserAtsSources.mockResolvedValue({
            status: 200,
            data: [],
        });
        mockPipelineApi.getUserAtsSourceHistory.mockResolvedValue({
            status: 200,
            data: [],
        });
        mockPipelineApi.discoverAtsSources.mockResolvedValue({
            data: [
                {
                    provider: 'lever',
                    identifier: 'acme',
                    config_key: 'site_identifier',
                    config: { site_identifier: 'acme', company_name: 'Acme Lever' },
                    display_name: 'Acme Lever',
                    source_url: 'https://jobs.lever.co/acme',
                    jobs_seen: 4,
                    match_reason: 'public ATS board returned active jobs',
                },
            ],
        });
        mockPipelineApi.createUserAtsSource.mockResolvedValue({
            data: {
                id: 'source-1',
                tenant_id: 'tenant-1',
                provider: 'lever',
                display_name: 'Acme Lever',
                status: 'active',
                sync_interval_minutes: 120,
                config: {},
                capabilities: ['list_jobs'],
                validation_status: 'pending',
                last_validated_at: null,
                last_error: null,
                is_user_source: true,
                owner_user_id: 'user-1',
                source_url: 'https://jobs.lever.co/acme',
                created_at: null,
                updated_at: null,
            },
        });
        mockPipelineApi.updateUserAtsSource.mockResolvedValue({
            data: {
                id: 'source-1',
                tenant_id: 'tenant-1',
                provider: 'lever',
                display_name: 'Acme Lever',
                status: 'disabled',
                sync_interval_minutes: 120,
                config: {},
                capabilities: ['list_jobs'],
                validation_status: 'pending',
                last_validated_at: null,
                last_error: null,
                is_user_source: true,
                owner_user_id: 'user-1',
                source_url: 'https://jobs.lever.co/acme',
                created_at: null,
                updated_at: null,
            },
        });
        mockPipelineApi.deleteUserAtsSource.mockResolvedValue({});
        mockPipelineApi.syncUserAtsSource.mockResolvedValue({
            data: {
                run_id: 'run-1',
                status: 'completed',
                jobs_seen: 4,
                jobs_imported: 2,
                jobs_deactivated: 0,
                provider: 'lever',
                dedupe_fingerprint_count: 2,
            },
        });
        mockPipelineApi.fetchSource.mockResolvedValue({
            data: {
                success: true,
                source: 'tokyodev',
                status: 'ok',
                fetched_count: 2,
                imported_count: 2,
                skipped_count: 0,
                warnings: [],
                next_eligible_at: null,
                failure_class: null,
                budget_remaining: 8,
            },
        });

        mockUploadResume.mockResolvedValue({
            alreadyExists: false,
            message: 'Resume uploaded successfully',
        });
    });

    describe('resume upload', () => {
        it('shows "Upload resume" when no file is present', () => {
            render(<DashboardControls />, { wrapper: createWrapper() });
            expect(screen.getByText('Upload resume')).toBeInTheDocument();
        });

        it('shows "Replace resume" and the filename after a successful upload', async () => {
            render(<DashboardControls />, { wrapper: createWrapper() });

            const fileInput = screen.getByTestId('resume-file-input');
            const file = new File([JSON.stringify({ name: 'Test' })], 'my-resume.json', {
                type: 'application/json',
            });

            await userEvent.upload(fileInput, file);

            await waitFor(() => {
                expect(screen.getByText('Replace resume')).toBeInTheDocument();
            });

            expect(screen.getByText('my-resume.json')).toBeInTheDocument();
            expect(toast.success).toHaveBeenCalledWith('Resume uploaded successfully');
        });

        it.each([true, false])('ignores late upload feedback after sign-out (success=%s)', async (success) => {
            mockUploadResume.mockImplementationOnce(async () => {
                clearPrivateQueryCache();
                if (!success) throw new Error('Previous user upload failed');
                return { alreadyExists: false, message: 'Previous user upload completed' };
            });
            render(<DashboardControls includeManagementSections={false} />, { wrapper: createWrapper() });
            const file = new File(['{}'], 'private.json', { type: 'application/json' });
            await userEvent.upload(screen.getByTestId('resume-file-input'), file);

            expect(mockUploadResume).toHaveBeenCalledWith(file);
            expect(screen.queryByText('private.json')).not.toBeInTheDocument();
            expect(toast.success).not.toHaveBeenCalled();
            expect(toast.error).not.toHaveBeenCalled();
        });

        it('shows upload failures with the new toast copy', async () => {
            mockUploadResume.mockRejectedValue(new Error('Network error'));

            render(<DashboardControls />, { wrapper: createWrapper() });

            const fileInput = screen.getByTestId('resume-file-input');
            const file = new File([JSON.stringify({ name: 'Test' })], 'resume.json', {
                type: 'application/json',
            });

            await userEvent.upload(fileInput, file);

            await waitFor(() => {
                expect(toast.error).toHaveBeenCalledWith('Resume upload failed: Network error');
            });
        });

        it('disables the upload affordance while uploading or running', () => {
            mockUsePipeline.mockReturnValue({
                runPipeline: mockRunPipeline,
                stopPipeline: mockStopPipeline,
                isRunning: false,
                isStopping: false,
                status: null,
                uploadResume: mockUploadResume,
                isUploading: true,
                isPreparingResume: false,
                resumeProcessingStep: undefined,
            });

            const { rerender } = render(<DashboardControls />, { wrapper: createWrapper() });
            expect(screen.getByText('Uploading').closest('button')).toBeDisabled();

            mockUsePipeline.mockReturnValue({
                runPipeline: mockRunPipeline,
                stopPipeline: mockStopPipeline,
                isRunning: true,
                isStopping: false,
                status: { status: 'running', step: 'loading_resume' },
                uploadResume: mockUploadResume,
                isUploading: false,
                isPreparingResume: false,
                resumeProcessingStep: undefined,
            });

            rerender(<DashboardControls />);
            expect(screen.getByText('Upload resume').closest('button')).toBeDisabled();
        });

        it('accepts supported file formats and forwards the uploaded file', async () => {
            render(<DashboardControls />, { wrapper: createWrapper() });

            const file = new File([JSON.stringify({ name: 'Test' })], 'resume.json', {
                type: 'application/json',
            });
            const fileInput = screen.getByTestId('resume-file-input');

            expect(fileInput).toHaveAttribute('accept', '.json,.yaml,.yml,.txt,.docx,.pdf');
            await userEvent.upload(fileInput, file);

            await waitFor(() => {
                expect(mockUploadResume).toHaveBeenCalledWith(file);
            });
        });

        it('blocks oversized files with the updated size warning', async () => {
            const file = new File(['x'], 'big.pdf', { type: 'application/pdf' });
            Object.defineProperty(file, 'size', { value: 3 * 1024 * 1024 });

            render(<DashboardControls />, { wrapper: createWrapper() });
            await userEvent.upload(screen.getByTestId('resume-file-input'), file);

            await waitFor(() => {
                expect(toast.error).toHaveBeenCalledWith('That file is over 2MB. Try a smaller one.');
            });

            expect(mockUploadResume).not.toHaveBeenCalled();
        });

        it('shows the saved-resume toast when the upload already exists', async () => {
            mockUploadResume.mockResolvedValue({
                alreadyExists: true,
                message: 'An identical resume has already been uploaded.',
            });

            render(<DashboardControls />, { wrapper: createWrapper() });
            const file = new File(['content'], 'existing-resume.json', { type: 'application/json' });
            await userEvent.upload(screen.getByTestId('resume-file-input'), file);

            await waitFor(() => {
                expect(toast.success).toHaveBeenCalledWith('This resume is already saved.');
            });
        });

        it('disables the run button while the resume is being prepared', () => {
            mockUsePipeline.mockReturnValue({
                runPipeline: mockRunPipeline,
                stopPipeline: mockStopPipeline,
                isRunning: false,
                isStopping: false,
                status: null,
                uploadResume: mockUploadResume,
                isUploading: false,
                isPreparingResume: true,
                resumeProcessingStep: undefined,
            });

            render(<DashboardControls />, { wrapper: createWrapper() });
            expect(screen.getByText('Preparing').closest('button')).toBeDisabled();
        });
    });

    describe('run matching', () => {
        it('calls runPipeline with an error callback when clicked', async () => {
            render(<DashboardControls />, { wrapper: createWrapper() });
            await userEvent.click(screen.getByText('Run matching'));

            await waitFor(() => {
                expect(mockRunPipeline).toHaveBeenCalledWith(expect.any(Function));
            });
        });

        it('surfaces runPipeline errors via toast', async () => {
            mockRunPipeline.mockImplementation((onError?: (msg: string) => void) => {
                onError?.('No resume found in browser storage. Please upload a resume first.');
            });

            render(<DashboardControls />, { wrapper: createWrapper() });
            await userEvent.click(screen.getByText('Run matching'));

            await waitFor(() => {
                expect(toast.error).toHaveBeenCalledWith(
                    'No resume found in browser storage. Please upload a resume first.'
                );
            });
        });
    });

    describe('mount behavior', () => {
        it('loads and displays an existing resume filename from IndexedDB', async () => {
            const { getResumeFilename } = await import('@/utils/indexedDB');
            (getResumeFilename as any).mockResolvedValue('saved-resume.pdf');

            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('Replace resume')).toBeInTheDocument();
            });
        });

        it('stays on "Upload resume" when no filename is stored', async () => {
            const { getResumeFilename } = await import('@/utils/indexedDB');
            (getResumeFilename as any).mockResolvedValue(null);

            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('Upload resume')).toBeInTheDocument();
            });
        });

        it('handles IndexedDB errors without crashing', async () => {
            const { getResumeFilename } = await import('@/utils/indexedDB');
            (getResumeFilename as any).mockRejectedValue(new Error('IndexedDB unavailable'));

            expect(() => render(<DashboardControls />, { wrapper: createWrapper() })).not.toThrow();
        });
    });

    describe('stats and status', () => {
        it('shows the new resume failure over an older completed run', () => {
            mockUsePipeline.mockReturnValue({
                status: { status: 'completed', stats: { jobs_seen: 0 } },
                resumeProcessingStatus: {
                    status: 'failed',
                    failure: { user_message: 'Model unavailable.', retryable: true, retry_after_seconds: 40 },
                },
            });
            render(<DashboardControls includeManagementSections={false} />, { wrapper: createWrapper() });
            expect(screen.getByRole('alert')).toHaveTextContent('Model unavailable. Try again in 40s.');
            expect(screen.queryByText(/No jobs are currently available/)).not.toBeInTheDocument();
        });

        it('does not infer an empty catalog when a partial run has source warnings', () => {
            mockUsePipeline.mockReturnValue({
                status: { status: 'completed', warnings: [{ code: 'partial', message: 'Only one source responded.' }] },
            });
            render(<DashboardControls includeManagementSections={false} />, { wrapper: createWrapper() });
            expect(screen.getByText('Only one source responded.')).toBeInTheDocument();
            expect(screen.queryByText(/No jobs are currently available/)).not.toBeInTheDocument();
        });

        it('renders non-zero stats and the idle action label', () => {
            mockUseStats.mockReturnValue({
                data: {
                    total_matches: 100,
                    active_matches: 60,
                    hidden_count: 20,
                    below_threshold_count: 20,
                },
            });

            render(<DashboardControls />, { wrapper: createWrapper() });
            expect(screen.getAllByText('100').length).toBeGreaterThan(0);
            expect(screen.getByText('Run matching')).toBeInTheDocument();
        });

        it('switches the action button to stop while the pipeline is running', () => {
            mockUsePipeline.mockReturnValue({
                runPipeline: mockRunPipeline,
                stopPipeline: mockStopPipeline,
                isRunning: true,
                isStopping: false,
                status: { status: 'running', step: 'matching' },
                uploadResume: mockUploadResume,
                isUploading: false,
                isPreparingResume: false,
                resumeProcessingStep: undefined,
            });

            render(<DashboardControls />, { wrapper: createWrapper() });
            expect(screen.getByText('Stop')).toBeInTheDocument();
        });

        it('renders the updated pending status copy', () => {
            mockUsePipeline.mockReturnValue({
                runPipeline: mockRunPipeline,
                stopPipeline: mockStopPipeline,
                isRunning: true,
                isStopping: false,
                status: { task_id: 'task-1', status: 'pending', step: 'initializing' },
                uploadResume: mockUploadResume,
                isUploading: false,
                isPreparingResume: false,
                resumeProcessingStep: undefined,
            });

            render(<DashboardControls />, { wrapper: createWrapper() });
            const startingUp = screen.getByText('Starting up');
            expect(startingUp).toBeInTheDocument();
            expect(within(startingUp.parentElement as HTMLElement).getByText('Active')).toBeInTheDocument();
        });

        it('shows a recoverable progress transport error without a task status', async () => {
            const retrySSE = vi.fn();
            mockUsePipeline.mockReturnValue({
                runPipeline: mockRunPipeline,
                stopPipeline: mockStopPipeline,
                isRunning: false,
                isStopping: false,
                status: null,
                connectionState: 'failed',
                sseError: 'Your session expired. Sign in again to view run progress.',
                retrySSE,
                uploadResume: mockUploadResume,
                isUploading: false,
                isPreparingResume: false,
                resumeProcessingStep: undefined,
            });

            render(<DashboardControls />, { wrapper: createWrapper() });

            const alert = screen.getByRole('alert');
            expect(alert).toHaveTextContent('Your session expired. Sign in again to view run progress.');
            await userEvent.click(within(alert).getByRole('button', { name: 'Retry progress updates' }));
            expect(retrySSE).toHaveBeenCalledOnce();
        });

        it('renders the completed state alongside the idle action label', () => {
            mockUsePipeline.mockReturnValue({
                runPipeline: mockRunPipeline,
                stopPipeline: mockStopPipeline,
                isRunning: false,
                isStopping: false,
                status: { status: 'completed', step: 'done' },
                uploadResume: mockUploadResume,
                isUploading: false,
                isPreparingResume: false,
                resumeProcessingStep: undefined,
            });

            render(<DashboardControls />, { wrapper: createWrapper() });
            expect(screen.getByText('Complete')).toBeInTheDocument();
            expect(screen.getByText('Run matching')).toBeInTheDocument();
        });

        it('renders configured fetch sources', async () => {
            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('TokyoDev')).toBeInTheDocument();
            });
            expect(screen.getByText('JobSpy + ATS')).toBeInTheDocument();
            expect(screen.getByText('Worker seed fetcher')).toBeInTheDocument();
            expect(screen.getByText('Worker ready')).toBeInTheDocument();
            expect(screen.getByText('JobSpy online')).toBeInTheDocument();
            expect(screen.getByText('Greenhouse ATS')).toBeInTheDocument();
            expect(screen.getByText('HubSpot')).toBeInTheDocument();
            expect(mockPipelineApi.getSources).toHaveBeenCalledWith({
                includeStatus: true,
            });
            expect(mockPipelineApi.getCloudIntegrations).toHaveBeenCalledTimes(1);
            expect(mockPipelineApi.getUserAtsSources).toHaveBeenCalledTimes(1);
        });

        it('lets admins trigger a Worker-backed seed fetch from the source card', async () => {
            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('TokyoDev')).toBeInTheDocument();
            });

            await userEvent.click(screen.getByRole('button', { name: /fetch/i }));

            expect(mockPipelineApi.fetchSource).toHaveBeenCalledWith('tokyodev');
            await waitFor(() => {
                expect(toast.success).toHaveBeenCalledWith('2 jobs imported from Tokyodev');
            });
        });

        it('reports partial fetch counts and warnings instead of a success toast', async () => {
            mockPipelineApi.fetchSource.mockResolvedValueOnce({ data: {
                success: true, source: 'tokyodev', status: 'partial', imported_count: 2,
                warnings: ['One page timed out.'],
            } });
            render(<DashboardControls />, { wrapper: createWrapper() });
            await userEvent.click(await screen.findByRole('button', { name: 'Fetch now' }));
            await waitFor(() => expect(toast).toHaveBeenCalledWith(
                'Partial fetch. 2 jobs imported from Tokyodev. One page timed out.',
            ));
            expect(toast.success).not.toHaveBeenCalled();
        });

        it('keeps a partial import visible when the catalog reloads', async () => {
            mockPipelineApi.getSources.mockResolvedValueOnce({ data: {
                success: true, total_count: 1, sources: [{
                    site_type: 'tokyodev', display_name: 'TokyoDev', tags: [], search_keywords: [],
                    fetch_mode: 'seed_website', options: {}, results_wanted: 30,
                    external_fetch_status: { enabled: true, configured: true, status: 'partial' },
                }],
            } });
            render(<DashboardControls />, { wrapper: createWrapper() });
            expect(await screen.findByText('Partial fetch')).toHaveClass('bg-warn-soft');
            expect(screen.queryByText('Worker unconfigured')).not.toBeInTheDocument();
        });

        it.each([
            ['external_seed_disabled_by_deployment_policy', 'External seed fetching is disabled by deployment policy.'],
            ['external_seed_disabled', 'External seed fetching is disabled.'],
            ['external_seed_source_not_allowed', 'External seed fetching is not enabled for this source.'],
        ])('preserves the source configuration error for %s', async (code, message) => {
            mockPipelineApi.fetchSource.mockRejectedValueOnce(Object.assign(new Error(message), {
                code, status: 403, retryable: false,
            }));
            render(<DashboardControls />, { wrapper: createWrapper() });
            await userEvent.click(await screen.findByRole('button', { name: 'Fetch now' }));
            await waitFor(() => expect(toast.error).toHaveBeenCalledWith(`Source fetch failed: ${message}`));
        });

        it('disables a seed fetch until the source cooldown expires', async () => {
            mockPipelineApi.getSources.mockResolvedValueOnce({ data: {
                success: true, total_count: 1, sources: [{
                    site_type: 'tokyodev', display_name: 'TokyoDev', tags: [], search_keywords: [],
                    fetch_mode: 'seed_website', options: {}, results_wanted: 30,
                    external_fetch_status: {
                        enabled: true, configured: true, status: 'rate_limited',
                        next_eligible_at: new Date(Date.now() + 60_000).toISOString(),
                    },
                }],
            } });
            render(<DashboardControls />, { wrapper: createWrapper() });
            expect(await screen.findByText(/Next fetch available/)).toBeInTheDocument();
            expect(screen.getByRole('button', { name: 'Fetch now' })).toBeDisabled();
        });

        it('reports a failed workspace sync instead of zero imported jobs', async () => {
            mockPipelineApi.syncCloudIntegration.mockResolvedValueOnce({ data: {
                status: 'failed', jobs_imported: 0, provider: 'lever',
                error_summary: 'Board unavailable.', retry_after_seconds: 90,
            } });
            render(<DashboardControls />, { wrapper: createWrapper() });
            const card = (await screen.findByText('HubSpot')).closest('div[class*="group"]') as HTMLElement;
            await userEvent.click(within(card).getByRole('button', { name: /sync/i }));
            await waitFor(() => expect(toast.error).toHaveBeenCalledWith('ATS sync failed: Board unavailable. Try again in 2 min.'));
            expect(toast.success).not.toHaveBeenCalled();
        });

        it('does not invent an empty catalog or retry inaccessible sources', async () => {
            mockPipelineApi.getSources.mockResolvedValueOnce({ data: { success: false, sources: [], message: 'Catalog offline.' } });
            mockPipelineApi.getCloudIntegrations.mockRejectedValueOnce(Object.assign(new Error('Denied'), { status: 403 }));
            mockPipelineApi.getUserAtsSources.mockResolvedValueOnce({ status: 404 });
            render(<DashboardControls />, { wrapper: createWrapper() });
            const alert = await screen.findByRole('alert');
            expect(alert).toHaveTextContent('Catalog offline.');
            expect(alert).toHaveTextContent('Check your workspace permissions.');
            expect(screen.queryByText('No job sources configured.')).not.toBeInTheDocument();
            await userEvent.click(within(alert).getByRole('button', { name: 'Retry' }));
            await screen.findByText('TokyoDev');
            expect(mockPipelineApi.getSources).toHaveBeenCalledTimes(2);
            expect(mockPipelineApi.getCloudIntegrations).toHaveBeenCalledTimes(1);
            expect(mockPipelineApi.getUserAtsSources).toHaveBeenCalledTimes(1);
        });

        it('does not render private or missing source URLs as empty links', async () => {
            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('Internal Feed')).toBeInTheDocument();
            });
            expect(screen.getByText('Internal Feed').closest('a')).toBeNull();
        });

        it('filters source search locally without refetching API status', async () => {
            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('TokyoDev')).toBeInTheDocument();
            });

            await userEvent.type(screen.getByLabelText('Search sources'), 'internal');

            await waitFor(() => {
                expect(screen.queryByText('TokyoDev')).not.toBeInTheDocument();
            });
            expect(screen.getByText('Internal Feed')).toBeInTheDocument();
            expect(mockPipelineApi.getSources).toHaveBeenCalledTimes(1);
            expect(mockPipelineApi.getSources).not.toHaveBeenCalledWith(
                expect.objectContaining({ search: 'internal' })
            );
        });

        it('filters source views and renders an empty filtered state', async () => {
            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('TokyoDev')).toBeInTheDocument();
            });

            await userEvent.click(screen.getByRole('button', { name: /API/i }));
            expect(screen.getByText('Indeed')).toBeInTheDocument();
            expect(screen.queryByText('TokyoDev')).not.toBeInTheDocument();

            await userEvent.click(screen.getByRole('button', { name: /Seed sites/i }));
            expect(screen.getByText('TokyoDev')).toBeInTheDocument();
            expect(screen.queryByText('Indeed')).not.toBeInTheDocument();

            await userEvent.click(screen.getByRole('button', { name: /ATS boards/i }));
            expect(screen.getByText('HubSpot')).toBeInTheDocument();
            expect(screen.queryByText('TokyoDev')).not.toBeInTheDocument();

            await userEvent.click(screen.getByRole('button', { name: /Paused/i }));
            expect(screen.getByText('No sources in this view.')).toBeInTheDocument();
        });

        it('renders source loading placeholders while catalog data is pending', () => {
            mockPipelineApi.getSources.mockReturnValue(new Promise(() => undefined));

            render(<DashboardControls />, { wrapper: createWrapper() });

            expect(document.querySelectorAll('.animate-pulse').length).toBeGreaterThan(0);
        });

        it('surfaces source status load errors and retries all source queries', async () => {
            mockPipelineApi.getSources.mockRejectedValueOnce(new Error('catalog offline'));
            mockPipelineApi.getCloudIntegrations.mockRejectedValueOnce(new Error('tenant offline'));
            mockPipelineApi.getUserAtsSources.mockRejectedValueOnce(new Error('user offline'));
            mockPipelineApi.getUserAtsSourceHistory.mockRejectedValueOnce(new Error('history offline'));

            render(<DashboardControls />, { wrapper: createWrapper() });

            const alert = await screen.findByRole('alert');
            expect(within(alert).getByText('Catalog: catalog offline')).toBeInTheDocument();
            expect(within(alert).getByText('Tenant ATS sources: tenant offline')).toBeInTheDocument();
            expect(within(alert).getByText('Your ATS sources: user offline')).toBeInTheDocument();
            expect(within(alert).getByText('Activity: history offline')).toBeInTheDocument();

            await userEvent.click(within(alert).getByRole('button', { name: /retry/i }));

            await waitFor(() => {
                expect(mockPipelineApi.getSources).toHaveBeenCalledTimes(2);
            });
            expect(mockPipelineApi.getCloudIntegrations).toHaveBeenCalledTimes(2);
            expect(mockPipelineApi.getUserAtsSources).toHaveBeenCalledTimes(2);
            expect(mockPipelineApi.getUserAtsSourceHistory).toHaveBeenCalledTimes(2);
        });

        it('waits for hosted auth readiness before loading protected source status', async () => {
            vi.stubEnv('VITE_AUTH_REQUIRED', 'true');
            mockUseAuth.mockReturnValue({
                user: null,
                token: null,
                tenants: [],
                selectedTenantId: null,
                isReady: false,
                restoreError: null,
                login: vi.fn(),
                logout: vi.fn(),
                retrySession: vi.fn(),
            });

            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(mockPipelineApi.getSources).not.toHaveBeenCalled();
            });
            expect(mockPipelineApi.getCloudIntegrations).not.toHaveBeenCalled();
            expect(mockPipelineApi.getUserAtsSources).not.toHaveBeenCalled();
            expect(mockPipelineApi.getUserAtsSourceHistory).not.toHaveBeenCalled();
        });

        it('loads source status without a user when hosted auth is disabled', async () => {
            mockUseAuth.mockReturnValue({
                user: null,
                token: null,
                tenants: [],
                selectedTenantId: null,
                isReady: true,
                restoreError: null,
                login: vi.fn(),
                logout: vi.fn(),
                retrySession: vi.fn(),
            });

            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(mockPipelineApi.getSources).toHaveBeenCalledWith({
                    includeStatus: true,
                });
            });
            expect(mockPipelineApi.getCloudIntegrations).toHaveBeenCalledTimes(1);
            expect(mockPipelineApi.getUserAtsSources).toHaveBeenCalledTimes(1);
            expect(mockPipelineApi.getUserAtsSourceHistory).toHaveBeenCalledTimes(1);
        });

        it('shows a session recovery message instead of a catalog error for auth failures', async () => {
            mockPipelineApi.getSources.mockRejectedValueOnce(
                Object.assign(new Error('Missing Authorization header.'), { status: 401 })
            );

            render(<DashboardControls />, { wrapper: createWrapper() });

            const alert = await screen.findByRole('alert');
            expect(
                within(alert).getByText('Session: Please sign in again to load source status.')
            ).toBeInTheDocument();
            expect(within(alert).queryByText(/Catalog:/)).not.toBeInTheDocument();
            expect(within(alert).queryByText(/Missing Authorization header/i)).not.toBeInTheDocument();
        });

        it('lets users add their own ATS source from the fetch panel', async () => {
            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('TokyoDev')).toBeInTheDocument();
            });

            await userEvent.click(screen.getByRole('button', { name: /add source/i }));
            await userEvent.type(screen.getByLabelText('Name'), 'Acme Lever');
            await userEvent.type(screen.getByLabelText('Careers URL'), 'https://jobs.lever.co/acme');
            await userEvent.selectOptions(screen.getByLabelText('Provider'), 'lever');
            await userEvent.click(screen.getByRole('button', { name: /^add$/i }));

            await waitFor(() => {
                expect(mockPipelineApi.createUserAtsSource).toHaveBeenCalledWith({
                    display_name: 'Acme Lever',
                    source_url: 'https://jobs.lever.co/acme',
                    provider: 'lever',
                    providers: ['lever'],
                    identifier: undefined,
                });
            });
            expect(toast.success).toHaveBeenCalledWith('Acme Lever added');
            expect(mockPipelineApi.syncUserAtsSource).not.toHaveBeenCalled();
        });

        it('shows initial sync completion and warning outcomes after source creation', async () => {
            mockPipelineApi.createUserAtsSource
                .mockResolvedValueOnce({
                    data: {
                        id: 'source-sync-ok',
                        tenant_id: 'tenant-1',
                        provider: 'lever',
                        display_name: 'Synced Lever',
                        status: 'active',
                        sync_interval_minutes: 120,
                        config: {},
                        capabilities: ['list_jobs'],
                        validation_status: 'pending',
                        last_validated_at: null,
                        last_error: null,
                        is_user_source: true,
                        owner_user_id: 'user-1',
                        source_url: 'https://jobs.lever.co/synced',
                        created_at: null,
                        updated_at: null,
                        initial_sync: {
                            status: 'completed',
                            jobs_seen: 4,
                            jobs_imported: 3,
                            jobs_deactivated: 0,
                            provider: 'lever',
                        },
                    },
                })
                .mockResolvedValueOnce({
                    data: {
                        id: 'source-sync-warn',
                        tenant_id: 'tenant-1',
                        provider: 'ashby',
                        display_name: 'Warned Ashby',
                        status: 'active',
                        sync_interval_minutes: 120,
                        config: {},
                        capabilities: ['list_jobs'],
                        validation_status: 'pending',
                        last_validated_at: null,
                        last_error: null,
                        is_user_source: true,
                        owner_user_id: 'user-1',
                        source_url: 'https://jobs.ashbyhq.com/warned',
                        created_at: null,
                        updated_at: null,
                        initial_sync: {
                            status: 'failed',
                            jobs_seen: 0,
                            jobs_imported: 0,
                            jobs_deactivated: 0,
                            provider: 'ashby',
                            error_summary: 'budget skipped',
                        },
                    },
                });

            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('TokyoDev')).toBeInTheDocument();
            });

            await userEvent.click(screen.getByRole('button', { name: /add source/i }));
            await userEvent.type(screen.getByLabelText('Name'), 'Synced Lever');
            await userEvent.click(screen.getByRole('button', { name: /^add$/i }));
            await waitFor(() => {
                expect(toast.success).toHaveBeenCalledWith('3 jobs imported from Lever');
            });

            await userEvent.click(screen.getByRole('button', { name: /add source/i }));
            await userEvent.type(screen.getByLabelText('Name'), 'Warned Ashby');
            await userEvent.click(screen.getByRole('button', { name: /^add$/i }));
            await waitFor(() => {
                expect(toast).toHaveBeenCalledWith('Initial sync failed: budget skipped');
            });
        });

        it('lets users add a provider board identifier without a careers URL', async () => {
            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('TokyoDev')).toBeInTheDocument();
            });

            await userEvent.click(screen.getByRole('button', { name: /add source/i }));
            await userEvent.selectOptions(screen.getByLabelText('Provider'), 'ashby');
            await userEvent.type(screen.getByLabelText('Board ID'), 'acme-board');
            await userEvent.click(screen.getByRole('button', { name: /^add$/i }));

            await waitFor(() => {
                expect(mockPipelineApi.createUserAtsSource).toHaveBeenCalledWith({
                    display_name: undefined,
                    source_url: undefined,
                    provider: 'ashby',
                    providers: undefined,
                    identifier: 'acme-board',
                });
            });
        });

        it('lets users check ATS discovery candidates before adding a source', async () => {
            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('TokyoDev')).toBeInTheDocument();
            });

            await userEvent.click(screen.getByRole('button', { name: /add source/i }));
            await userEvent.type(screen.getByLabelText('Name'), 'Acme');
            await userEvent.click(screen.getByRole('button', { name: /check/i }));

            await waitFor(() => {
                expect(mockPipelineApi.discoverAtsSources).toHaveBeenCalledWith({
                    display_name: 'Acme',
                    source_url: undefined,
                    provider: undefined,
                    providers: undefined,
                    identifier: undefined,
                });
            });
            expect(screen.getByText('4 jobs')).toBeInTheDocument();

            const discoveryResult = screen.getByText('acme').closest('div[class*="border"]') as HTMLElement;
            await userEvent.click(within(discoveryResult).getByRole('button', { name: /^add$/i }));

            await waitFor(() => {
                expect(mockPipelineApi.createUserAtsSource).toHaveBeenCalledWith({
                    display_name: 'Acme',
                    source_url: 'https://jobs.lever.co/acme',
                    provider: 'lever',
                    identifier: 'acme',
                });
            });
        });

        it('labels source job limits as fetch caps instead of current job counts', async () => {
            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('TokyoDev')).toBeInTheDocument();
            });

            const tokyoDevCard = screen.getByText('TokyoDev').closest('div[class*="group"]') as HTMLElement;
            expect(within(tokyoDevCard).getByText('Fetch cap')).toBeInTheDocument();
            expect(within(tokyoDevCard).getByText('Max 250/fetch')).toBeInTheDocument();
        });

        it('renders distinct source health, outcome, and paused states', async () => {
            mockPipelineApi.getSources.mockResolvedValueOnce({
                data: {
                    success: true,
                    jobspy_url: null,
                    api_based_fetching: true,
                    search_query: null,
                    total_count: 5,
                    filtered_count: 5,
                    seed_websites: [],
                    sources: [
                        {
                            site_type: 'worker_ok',
                            display_name: 'Worker OK',
                            seed_url: 'https://www.tokyodev.com/jobs',
                            description: 'Updated worker feed.',
                            tags: ['seed'],
                            search_keywords: ['worker'],
                            fetch_mode: 'seed_website',
                            provider_name: 'Worker seed fetcher',
                            search_term: '',
                            location: null,
                            country: null,
                            results_wanted: 7,
                            hours_old: null,
                            options: {},
                            api_health: null,
                            external_fetch_status: {
                                enabled: true,
                                configured: true,
                                status: 'ok',
                                provider: 'cloudflare_worker_seed',
                                last_attempt_at: null,
                                last_success_at: null,
                                next_eligible_at: null,
                                failure_class: null,
                                budget_remaining: null,
                            },
                        },
                        {
                            site_type: 'worker_degraded',
                            display_name: 'Worker Degraded',
                            seed_url: 'https://japan-dev.com/jobs',
                            description: 'Worker has warnings.',
                            tags: ['seed'],
                            search_keywords: ['worker'],
                            fetch_mode: 'seed_website',
                            provider_name: 'Worker seed fetcher',
                            search_term: '',
                            location: null,
                            country: null,
                            results_wanted: 7,
                            hours_old: null,
                            options: {},
                            api_health: null,
                            external_fetch_status: {
                                enabled: true,
                                configured: true,
                                status: 'degraded',
                                provider: 'cloudflare_worker_seed',
                                last_attempt_at: null,
                                last_success_at: null,
                                next_eligible_at: null,
                                failure_class: null,
                                budget_remaining: undefined,
                            },
                        },
                        {
                            site_type: 'worker_paused',
                            display_name: 'Worker Paused',
                            seed_url: 'https://www.tokyodev.com/jobs',
                            description: 'Worker is disabled.',
                            tags: ['seed'],
                            search_keywords: ['worker'],
                            fetch_mode: 'seed_website',
                            provider_name: 'Worker seed fetcher',
                            search_term: '',
                            location: null,
                            country: null,
                            results_wanted: 7,
                            hours_old: null,
                            options: {},
                            api_health: null,
                            external_fetch_status: {
                                enabled: false,
                                configured: true,
                                status: 'disabled',
                                provider: 'cloudflare_worker_seed',
                                last_attempt_at: null,
                                last_success_at: null,
                                next_eligible_at: null,
                                failure_class: null,
                                budget_remaining: 0,
                            },
                        },
                        {
                            site_type: 'worker_policy_disabled',
                            display_name: 'Worker Policy Disabled',
                            seed_url: 'https://japan-dev.com/jobs',
                            description: 'Disabled for hosted deployment.',
                            tags: ['seed'],
                            search_keywords: ['worker'],
                            fetch_mode: 'seed_website',
                            provider_name: 'Worker seed fetcher',
                            search_term: '',
                            location: null,
                            country: null,
                            results_wanted: 7,
                            hours_old: null,
                            options: {},
                            api_health: null,
                            deployment_allowed: false,
                            disabled_reason: 'disabled_by_deployment_policy',
                            external_fetch_status: {
                                enabled: false,
                                configured: false,
                                status: 'disabled',
                                provider: 'cloudflare_worker_seed',
                                last_attempt_at: null,
                                last_success_at: null,
                                next_eligible_at: null,
                                failure_class: null,
                                budget_remaining: null,
                                disabled_reason: 'disabled_by_deployment_policy',
                            },
                        },
                        {
                            site_type: 'jobspy_timeout',
                            display_name: 'JobSpy Timeout',
                            seed_url: 'https://www.indeed.com',
                            description: 'API timeout.',
                            tags: ['api'],
                            search_keywords: ['jobspy'],
                            fetch_mode: 'jobspy_api',
                            provider_name: 'JobSpy',
                            search_term: 'engineer',
                            location: null,
                            country: null,
                            results_wanted: 4,
                            hours_old: null,
                            options: {},
                            api_health: {
                                available: false,
                                status: 'timeout',
                                endpoint: 'https://jobspy.example/health',
                                status_code: null,
                                response_time_ms: null,
                                error: 'timeout',
                            },
                        },
                        {
                            site_type: 'jobspy_unconfigured',
                            display_name: 'JobSpy Unconfigured',
                            seed_url: 'https://www.linkedin.com/jobs',
                            description: 'API not configured.',
                            tags: ['api'],
                            search_keywords: ['jobspy'],
                            fetch_mode: 'jobspy_api',
                            provider_name: 'JobSpy',
                            search_term: 'engineer',
                            location: null,
                            country: null,
                            results_wanted: 4,
                            hours_old: null,
                            options: {},
                            api_health: {
                                available: false,
                                status: 'not_configured',
                                endpoint: null,
                                status_code: null,
                                response_time_ms: null,
                                error: null,
                            },
                        },
                    ],
                },
            });
            mockPipelineApi.getUserAtsSources.mockResolvedValueOnce({
                status: 200,
                data: [
                    {
                        id: 'source-initial-outcome',
                        tenant_id: 'tenant-1',
                        provider: 'greenhouse',
                        display_name: 'Initial Outcome Source',
                        status: 'active',
                        sync_interval_minutes: 120,
                        config: {},
                        capabilities: ['list_jobs'],
                        validation_status: 'pending',
                        last_validated_at: 'invalid-date',
                        last_error: 'Provider returned a warning',
                        is_user_source: true,
                        owner_user_id: 'user-1',
                        source_url: 'https://boards.greenhouse.io/initial-outcome',
                        created_at: null,
                        updated_at: null,
                        initial_sync: {
                            status: 'completed',
                            provider: 'greenhouse',
                            run_id: 'run-initial',
                            jobs_seen: 9,
                            jobs_imported: 3,
                            jobs_deactivated: 0,
                            error_summary: null,
                            retry_after_seconds: null,
                        },
                    },
                ],
            });

            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('Worker OK')).toBeInTheDocument();
            });
            expect(screen.getByText('Worker updated')).toBeInTheDocument();
            expect(screen.getByText('Worker degraded')).toBeInTheDocument();
            expect(screen.getByText('Worker disabled')).toBeInTheDocument();
            expect(screen.getByText('Policy disabled')).toBeInTheDocument();
            expect(screen.getByText('Disabled by deployment policy')).toBeInTheDocument();
            expect(screen.getByText('JobSpy timeout')).toBeInTheDocument();
            expect(screen.getByText('JobSpy not configured')).toBeInTheDocument();
            expect(screen.getAllByText('Ready to fetch').length).toBeGreaterThan(0);
            expect(screen.getAllByText('Check API health').length).toBeGreaterThan(0);
            expect(screen.getByText('3 imported / 9 seen')).toBeInTheDocument();
            expect(screen.getByText('Provider returned a warning')).toBeInTheDocument();
        });

        it('shows discovery empty and error states without creating a source', async () => {
            mockPipelineApi.discoverAtsSources
                .mockResolvedValueOnce({ data: [] })
                .mockRejectedValueOnce(new Error('discovery offline'));

            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('TokyoDev')).toBeInTheDocument();
            });

            await userEvent.click(screen.getByRole('button', { name: /add source/i }));
            await userEvent.type(screen.getByLabelText('Name'), 'Missing Board');
            await userEvent.click(screen.getByRole('button', { name: /check/i }));

            await waitFor(() => {
                expect(toast.error).toHaveBeenCalledWith('No supported ATS board found.');
            });
            expect(screen.getByText(/No supported ATS board matched/)).toBeInTheDocument();

            await userEvent.type(screen.getByLabelText('Board ID'), 'retry');
            await userEvent.click(screen.getByRole('button', { name: /check/i }));

            await waitFor(() => {
                expect(toast.error).toHaveBeenCalledWith('ATS source check failed: discovery offline');
            });
            expect(screen.getByText('discovery offline')).toBeInTheDocument();
            expect(mockPipelineApi.createUserAtsSource).not.toHaveBeenCalled();
        });

        it('clears discovery candidates when source inputs change', async () => {
            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('TokyoDev')).toBeInTheDocument();
            });

            await userEvent.click(screen.getByRole('button', { name: /add source/i }));
            await userEvent.type(screen.getByLabelText('Name'), 'Acme');
            await userEvent.click(screen.getByRole('button', { name: /check/i }));

            await waitFor(() => {
                expect(screen.getByText('4 jobs')).toBeInTheDocument();
            });

            await userEvent.type(screen.getByLabelText('Board ID'), 'changed');

            expect(screen.queryByText('4 jobs')).not.toBeInTheDocument();
        });

        it('lets users search by board identifier alone across supported ATS providers', async () => {
            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('TokyoDev')).toBeInTheDocument();
            });

            await userEvent.click(screen.getByRole('button', { name: /add source/i }));
            await userEvent.type(screen.getByLabelText('Board ID'), 'acme');
            await userEvent.click(screen.getByRole('button', { name: /^add$/i }));

            await waitFor(() => {
                expect(mockPipelineApi.createUserAtsSource).toHaveBeenCalledWith({
                    display_name: undefined,
                    source_url: undefined,
                    provider: undefined,
                    providers: undefined,
                    identifier: 'acme',
                });
            });
        });

        it('validates empty user ATS source submissions before calling the API', async () => {
            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('TokyoDev')).toBeInTheDocument();
            });

            await userEvent.click(screen.getByRole('button', { name: /add source/i }));
            await userEvent.click(screen.getByRole('button', { name: /^add$/i }));

            expect(toast.error).toHaveBeenCalledWith(
                'Add a source name, careers URL, or board identifier.'
            );
            expect(mockPipelineApi.createUserAtsSource).not.toHaveBeenCalled();
        });

        it('shows source history and can re-add a deleted source snapshot', async () => {
            mockPipelineApi.getUserAtsSourceHistory.mockResolvedValue({
                status: 200,
                data: [
                    {
                        id: 'history-1',
                        action: 'integration.user_source_deleted',
                        resource_id: 'source-old',
                        provider: 'greenhouse',
                        display_name: 'Deleted Acme',
                        identifier: 'acme',
                        source_url: 'https://boards.greenhouse.io/acme',
                        status: 'active',
                        occurred_at: '2026-05-24T00:00:00Z',
                        readd_payload: {
                            display_name: 'Deleted Acme',
                            provider: 'greenhouse',
                            identifier: 'acme',
                            source_url: 'https://boards.greenhouse.io/acme',
                            sync_interval_minutes: 120,
                            status: 'active',
                        },
                    },
                    {
                        id: 'history-2',
                        action: 'integration.user_source_updated',
                        resource_id: 'source-updated',
                        provider: 'lever',
                        display_name: 'Updated Beta',
                        identifier: 'beta',
                        source_url: 'https://jobs.lever.co/beta',
                        status: 'active',
                        occurred_at: '2026-05-23T00:00:00Z',
                        readd_payload: null,
                    },
                    {
                        id: 'history-3',
                        action: 'integration.user_source_sync_triggered',
                        resource_id: 'source-synced',
                        provider: 'ashby',
                        display_name: 'Synced Gamma',
                        identifier: 'gamma',
                        source_url: 'https://jobs.ashbyhq.com/gamma',
                        status: 'active',
                        occurred_at: '2026-05-22T00:00:00Z',
                        readd_payload: null,
                    },
                ],
            });

            render(<DashboardControls />, { wrapper: createWrapper() });

            const activityButton = screen.getByRole('button', { name: /activity/i });
            expect(activityButton).toHaveAttribute('aria-expanded', 'false');
            await userEvent.click(activityButton);
            expect(activityButton).toHaveAttribute('aria-expanded', 'true');

            await waitFor(() => {
                expect(screen.getByText('Deleted Acme')).toBeInTheDocument();
            });
            expect(screen.getByText('Updated Beta')).toBeInTheDocument();
            expect(screen.getByText('Synced Gamma')).toBeInTheDocument();

            await userEvent.click(screen.getByRole('button', { name: /deleted/i }));
            expect(screen.getByText('Deleted Acme')).toBeInTheDocument();
            expect(screen.queryByText('Updated Beta')).not.toBeInTheDocument();
            expect(screen.queryByText('Synced Gamma')).not.toBeInTheDocument();

            await userEvent.click(screen.getByRole('button', { name: /recoverable/i }));
            expect(screen.getByText('Deleted Acme')).toBeInTheDocument();
            expect(screen.queryByText('Updated Beta')).not.toBeInTheDocument();
            expect(screen.queryByText('Synced Gamma')).not.toBeInTheDocument();

            await userEvent.click(screen.getByRole('button', { name: /synced/i }));
            expect(screen.getByText('Synced Gamma')).toBeInTheDocument();
            expect(screen.queryByText('Deleted Acme')).not.toBeInTheDocument();

            await userEvent.click(screen.getByRole('button', { name: /recoverable/i }));
            await userEvent.click(screen.getByRole('button', { name: /re-add/i }));

            await waitFor(() => {
                expect(mockPipelineApi.createUserAtsSource).toHaveBeenCalledWith({
                    display_name: 'Deleted Acme',
                    provider: 'greenhouse',
                    identifier: 'acme',
                    source_url: 'https://boards.greenhouse.io/acme',
                    sync_interval_minutes: 120,
                    status: 'active',
                });
            });
        });

        it('rejects unsupported careers URLs before creating a user ATS source', async () => {
            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('TokyoDev')).toBeInTheDocument();
            });

            await userEvent.click(screen.getByRole('button', { name: /add source/i }));
            await userEvent.type(screen.getByLabelText('Name'), 'Acme Careers');
            await userEvent.type(screen.getByLabelText('Careers URL'), 'https://careers.example.com/acme');
            await userEvent.click(screen.getByRole('button', { name: /^add$/i }));

            expect(toast.error).toHaveBeenCalledWith('Use a Greenhouse, Lever, or Ashby board URL.');
            expect(mockPipelineApi.createUserAtsSource).not.toHaveBeenCalled();
        });

        it('renders seed, JobSpy, custom, and degraded source status labels', async () => {
            mockPipelineApi.getCloudIntegrations.mockResolvedValue({ status: 200, data: [] });
            mockPipelineApi.getUserAtsSources.mockResolvedValue({ status: 200, data: [] });
            mockPipelineApi.getSources.mockResolvedValue({
                data: {
                    success: true,
                    jobspy_url: null,
                    api_based_fetching: false,
                    search_query: null,
                    total_count: 8,
                    filtered_count: 8,
                    seed_websites: [],
                    sources: [
                        {
                            site_type: 'rate_limited_seed',
                            display_name: 'Rate Limited Seed',
                            seed_url: 'https://example.com/jobs',
                            description: null,
                            tags: [],
                            search_keywords: ['rate'],
                            fetch_mode: 'seed_website',
                            provider_name: null,
                            search_term: null,
                            location: null,
                            country: null,
                            results_wanted: 1,
                            hours_old: null,
                            options: {},
                            api_health: null,
                            external_fetch_status: { enabled: true, configured: true, status: 'rate_limited' },
                        },
                        {
                            site_type: 'degraded_seed',
                            display_name: 'Degraded Seed',
                            seed_url: null,
                            description: null,
                            tags: [],
                            search_keywords: ['degraded'],
                            fetch_mode: 'seed_website',
                            provider_name: null,
                            search_term: null,
                            location: null,
                            country: null,
                            results_wanted: 1,
                            hours_old: null,
                            options: {},
                            api_health: null,
                            external_fetch_status: { enabled: true, configured: true, status: 'degraded' },
                        },
                        {
                            site_type: 'disabled_seed',
                            display_name: 'Disabled Seed',
                            seed_url: null,
                            description: null,
                            tags: [],
                            search_keywords: ['disabled'],
                            fetch_mode: 'seed_website',
                            provider_name: null,
                            search_term: null,
                            location: null,
                            country: null,
                            results_wanted: 1,
                            hours_old: null,
                            options: {},
                            api_health: null,
                            external_fetch_status: { enabled: false, configured: true, status: 'disabled' },
                        },
                        {
                            site_type: 'unconfigured_seed',
                            display_name: 'Unconfigured Seed',
                            seed_url: null,
                            description: null,
                            tags: [],
                            search_keywords: ['unconfigured'],
                            fetch_mode: 'seed_website',
                            provider_name: null,
                            search_term: null,
                            location: null,
                            country: null,
                            results_wanted: 1,
                            hours_old: null,
                            options: {},
                            api_health: null,
                            external_fetch_status: { enabled: false, configured: false, status: 'not_configured' },
                        },
                        {
                            site_type: 'jobspy_missing',
                            display_name: 'JobSpy Missing',
                            seed_url: null,
                            description: null,
                            tags: [],
                            search_keywords: ['jobspy'],
                            fetch_mode: 'jobspy_api',
                            provider_name: null,
                            search_term: null,
                            location: null,
                            country: null,
                            results_wanted: 1,
                            hours_old: null,
                            options: {},
                            api_health: { available: false, status: 'not_configured' },
                        },
                        {
                            site_type: 'jobspy_timeout',
                            display_name: 'JobSpy Timeout',
                            seed_url: null,
                            description: null,
                            tags: [],
                            search_keywords: ['jobspy'],
                            fetch_mode: 'jobspy_api',
                            provider_name: null,
                            search_term: null,
                            location: null,
                            country: null,
                            results_wanted: 1,
                            hours_old: null,
                            options: {},
                            api_health: { available: false, status: 'timeout' },
                        },
                        {
                            site_type: 'jobspy_offline',
                            display_name: 'JobSpy Offline',
                            seed_url: null,
                            description: null,
                            tags: [],
                            search_keywords: ['jobspy'],
                            fetch_mode: 'jobspy_api',
                            provider_name: null,
                            search_term: null,
                            location: null,
                            country: null,
                            results_wanted: 1,
                            hours_old: null,
                            options: {},
                            api_health: { available: false, status: 'error' },
                        },
                        {
                            site_type: 'rss',
                            display_name: 'RSS Board',
                            seed_url: null,
                            description: null,
                            tags: [],
                            search_keywords: ['rss'],
                            fetch_mode: 'rss_feed',
                            provider_name: null,
                            search_term: null,
                            location: null,
                            country: null,
                            results_wanted: 1,
                            hours_old: null,
                            options: { nested: { source: 'rss' }, enabled: true },
                            api_health: null,
                        },
                    ],
                },
            });

            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('Rate Limited Seed')).toBeInTheDocument();
            });
            expect(screen.getByText('Worker cooling down')).toBeInTheDocument();
            expect(screen.getByText('Worker degraded')).toBeInTheDocument();
            expect(screen.getByText('Worker disabled')).toBeInTheDocument();
            expect(screen.getByText('Worker unconfigured')).toBeInTheDocument();
            expect(screen.getByText('JobSpy not configured')).toBeInTheDocument();
            expect(screen.getByText('JobSpy timeout')).toBeInTheDocument();
            expect(screen.getByText('JobSpy offline')).toBeInTheDocument();
            expect(screen.getByText('rss feed')).toBeInTheDocument();
            expect(screen.getByText('Seed and custom sources')).toBeInTheDocument();
        });

        it('surfaces source fetch and user source mutation failures', async () => {
            mockPipelineApi.fetchSource.mockRejectedValueOnce({
                response: { data: { warnings: ['worker quota exhausted'] } },
            });
            mockPipelineApi.createUserAtsSource.mockRejectedValueOnce({
                response: { data: { error: 'duplicate source' } },
            });
            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('TokyoDev')).toBeInTheDocument();
            });

            await userEvent.click(screen.getByRole('button', { name: /fetch/i }));
            await waitFor(() => {
                expect(toast.error).toHaveBeenCalledWith(
                    'Source fetch failed: worker quota exhausted'
                );
            });

            await userEvent.click(screen.getByRole('button', { name: /add source/i }));
            await userEvent.type(screen.getByLabelText('Name'), 'Duplicate Source');
            await userEvent.click(screen.getByRole('button', { name: /^add$/i }));

            await waitFor(() => {
                expect(toast.error).toHaveBeenCalledWith(
                    'ATS source add failed: duplicate source'
                );
            });
        });

        it('lets users sync, disable, and delete managed ATS sources', async () => {
            mockPipelineApi.getUserAtsSources.mockResolvedValue({
                status: 200,
                data: [
                    {
                        id: 'source-1',
                        tenant_id: 'tenant-1',
                        provider: 'lever',
                        display_name: 'Acme Lever',
                        status: 'active',
                        sync_interval_minutes: 120,
                        config: {},
                        capabilities: ['list_jobs'],
                        validation_status: 'pending',
                        last_validated_at: null,
                        last_error: null,
                        is_user_source: true,
                        owner_user_id: 'user-1',
                        source_url: 'https://jobs.lever.co/acme',
                        created_at: null,
                        updated_at: null,
                    },
                ],
            });
            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('Acme Lever')).toBeInTheDocument();
            });
            const sourceCard = screen.getByText('Acme Lever').closest('div[class*="group"]') as HTMLElement;

            for (const label of ['Sync now', 'Disable', 'Edit', 'Delete']) {
                const actionButton = within(sourceCard).getByRole('button', { name: new RegExp(label, 'i') });
                const directText = Array.from(actionButton.childNodes)
                    .filter((node) => node.nodeType === Node.TEXT_NODE)
                    .map((node) => node.textContent?.trim() ?? '')
                    .join('');

                expect(actionButton).toHaveClass('h-9', 'w-9');
                expect(actionButton).toHaveAttribute('title', label);
                expect(directText).toBe('');
            }

            await userEvent.click(within(sourceCard).getByRole('button', { name: /sync/i }));
            await waitFor(() => {
                expect(mockPipelineApi.syncUserAtsSource).toHaveBeenCalledWith('source-1', true);
            });
            expect(toast.success).toHaveBeenCalledWith('2 jobs imported from Lever');

            await userEvent.click(within(sourceCard).getByRole('button', { name: /disable/i }));
            await waitFor(() => {
                expect(mockPipelineApi.updateUserAtsSource).toHaveBeenCalledWith('source-1', {
                    status: 'disabled',
                });
            });

            const deleteButton = within(sourceCard).getByRole('button', { name: /delete/i });
            await userEvent.click(deleteButton);
            expect(mockPipelineApi.deleteUserAtsSource).not.toHaveBeenCalled();
            expect(screen.getByRole('dialog', { name: /delete ATS source/i })).toBeInTheDocument();
            expect(screen.getByRole('button', { name: /cancel/i })).toHaveFocus();
            await userEvent.keyboard('{Escape}');
            expect(screen.queryByRole('dialog', { name: /delete ATS source/i })).not.toBeInTheDocument();
            expect(deleteButton).toHaveFocus();

            let resolveDelete: (value?: unknown) => void = () => undefined;
            mockPipelineApi.deleteUserAtsSource.mockImplementationOnce(() => new Promise((resolve) => {
                resolveDelete = resolve;
            }));

            await userEvent.click(deleteButton);
            await userEvent.click(screen.getByRole('button', { name: /delete source/i }));
            await waitFor(() => {
                expect(mockPipelineApi.deleteUserAtsSource).toHaveBeenCalledWith('source-1');
            });
            await userEvent.keyboard('{Escape}');
            expect(screen.getByRole('dialog', { name: /delete ATS source/i })).toBeInTheDocument();
            resolveDelete({});
            await waitFor(() => {
                expect(screen.queryByRole('dialog', { name: /delete ATS source/i })).not.toBeInTheDocument();
            });
        });

        it('lets admins manage workspace ATS integrations from source cards', async () => {
            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('HubSpot')).toBeInTheDocument();
            });
            const sourceCard = screen.getByText('HubSpot').closest('div[class*="group"]') as HTMLElement;

            expect(within(sourceCard).getByText('Workspace ATS source')).toBeInTheDocument();

            await userEvent.click(within(sourceCard).getByRole('button', { name: /sync/i }));
            await waitFor(() => {
                expect(mockPipelineApi.syncCloudIntegration).toHaveBeenCalledWith('integration-1', true);
            });
            expect(mockPipelineApi.syncUserAtsSource).not.toHaveBeenCalled();

            await userEvent.click(within(sourceCard).getByRole('button', { name: /disable/i }));
            await waitFor(() => {
                expect(mockPipelineApi.updateCloudIntegration).toHaveBeenCalledWith('integration-1', {
                    status: 'disabled',
                });
            });
            expect(mockPipelineApi.updateUserAtsSource).not.toHaveBeenCalled();

            await userEvent.click(within(sourceCard).getByRole('button', { name: /edit/i }));
            expect(within(sourceCard).queryByLabelText('Careers URL')).not.toBeInTheDocument();
            expect(within(sourceCard).queryByLabelText('Provider')).not.toBeInTheDocument();
            expect(within(sourceCard).queryByLabelText('Board ID')).not.toBeInTheDocument();
            await userEvent.clear(within(sourceCard).getByLabelText('Name'));
            await userEvent.type(within(sourceCard).getByLabelText('Name'), 'HubSpot Japan');
            await userEvent.clear(within(sourceCard).getByLabelText('Sync minutes'));
            await userEvent.type(within(sourceCard).getByLabelText('Sync minutes'), '240');
            await userEvent.click(within(sourceCard).getByRole('button', { name: /save/i }));
            await waitFor(() => {
                expect(mockPipelineApi.updateCloudIntegration).toHaveBeenCalledWith('integration-1', {
                    display_name: 'HubSpot Japan',
                    sync_interval_minutes: 240,
                });
            });

            await userEvent.click(within(sourceCard).getByRole('button', { name: /delete/i }));
            await userEvent.click(screen.getByRole('button', { name: /delete source/i }));
            await waitFor(() => {
                expect(mockPipelineApi.deleteCloudIntegration).toHaveBeenCalledWith('integration-1');
            });
            expect(mockPipelineApi.deleteUserAtsSource).not.toHaveBeenCalled();
        });

        it('hides workspace source actions when the API denies management', async () => {
            mockPipelineApi.getCloudIntegrations.mockResolvedValueOnce({
                status: 200,
                data: [
                    {
                        id: 'integration-readonly',
                        tenant_id: 'tenant-1',
                        provider: 'greenhouse',
                        display_name: 'Read Only ATS',
                        status: 'active',
                        sync_interval_minutes: 120,
                        config: {},
                        capabilities: ['list_jobs'],
                        validation_status: 'pending',
                        last_validated_at: null,
                        last_error: null,
                        source_kind: 'workspace',
                        can_manage: false,
                        allowed_actions: [],
                        status_reason: 'Tenant admin required',
                    },
                ],
            });

            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('Read Only ATS')).toBeInTheDocument();
            });
            const sourceCard = screen.getByText('Read Only ATS').closest('div[class*="group"]') as HTMLElement;

            expect(within(sourceCard).getByText('Tenant admin required')).toBeInTheDocument();
            expect(within(sourceCard).queryByRole('button', { name: /sync/i })).not.toBeInTheDocument();
            expect(within(sourceCard).queryByRole('button', { name: /disable/i })).not.toBeInTheDocument();
            expect(within(sourceCard).queryByRole('button', { name: /edit/i })).not.toBeInTheDocument();
            expect(within(sourceCard).queryByRole('button', { name: /delete/i })).not.toBeInTheDocument();
        });

        it('renders only backend-permitted managed source actions', async () => {
            mockPipelineApi.getCloudIntegrations.mockResolvedValueOnce({ status: 200, data: [] });
            mockPipelineApi.getUserAtsSources.mockResolvedValueOnce({
                status: 200,
                data: [
                    {
                        id: 'source-sync-only',
                        tenant_id: 'tenant-1',
                        provider: 'lever',
                        display_name: 'Sync Only Source',
                        status: 'active',
                        sync_interval_minutes: 120,
                        config: {},
                        capabilities: ['list_jobs'],
                        validation_status: 'pending',
                        last_validated_at: null,
                        last_error: null,
                        is_user_source: true,
                        owner_user_id: 'user-1',
                        source_url: 'https://jobs.lever.co/sync-only',
                        created_at: null,
                        updated_at: null,
                        can_manage: true,
                        allowed_actions: ['sync'],
                    },
                    {
                        id: 'source-edit-only',
                        tenant_id: 'tenant-1',
                        provider: 'greenhouse',
                        display_name: 'Edit Only Source',
                        status: 'active',
                        sync_interval_minutes: 120,
                        config: {},
                        capabilities: ['list_jobs'],
                        validation_status: 'pending',
                        last_validated_at: null,
                        last_error: null,
                        is_user_source: true,
                        owner_user_id: 'user-1',
                        source_url: 'https://boards.greenhouse.io/edit-only',
                        created_at: null,
                        updated_at: null,
                        can_manage: true,
                        allowed_actions: ['edit'],
                    },
                ],
            });

            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('Sync Only Source')).toBeInTheDocument();
            });
            const syncCard = screen.getByText('Sync Only Source').closest('div[class*="group"]') as HTMLElement;
            expect(within(syncCard).getByRole('button', { name: /sync/i })).toBeInTheDocument();
            expect(within(syncCard).queryByRole('button', { name: /disable/i })).not.toBeInTheDocument();
            expect(within(syncCard).queryByRole('button', { name: /edit/i })).not.toBeInTheDocument();
            expect(within(syncCard).queryByRole('button', { name: /delete/i })).not.toBeInTheDocument();

            const editCard = screen.getByText('Edit Only Source').closest('div[class*="group"]') as HTMLElement;
            expect(within(editCard).queryByRole('button', { name: /sync/i })).not.toBeInTheDocument();
            expect(within(editCard).queryByRole('button', { name: /disable/i })).not.toBeInTheDocument();
            expect(within(editCard).getByRole('button', { name: /edit/i })).toBeInTheDocument();
            expect(within(editCard).queryByRole('button', { name: /delete/i })).not.toBeInTheDocument();
        });

        it('guards stale managed source action clicks when permissions change under the rendered card', async () => {
            const allowedActions = ['sync', 'edit', 'disable', 'delete'];
            mockPipelineApi.getCloudIntegrations.mockResolvedValueOnce({ status: 200, data: [] });
            mockPipelineApi.getUserAtsSources.mockResolvedValueOnce({
                status: 200,
                data: [
                    {
                        id: 'source-stale-actions',
                        tenant_id: 'tenant-1',
                        provider: 'lever',
                        display_name: 'Stale Action Source',
                        status: 'active',
                        sync_interval_minutes: 120,
                        config: {},
                        capabilities: ['list_jobs'],
                        validation_status: 'pending',
                        last_validated_at: null,
                        last_error: null,
                        is_user_source: true,
                        owner_user_id: 'user-1',
                        source_url: 'https://jobs.lever.co/stale',
                        created_at: null,
                        updated_at: null,
                        can_manage: true,
                        allowed_actions: allowedActions,
                    },
                ],
            });

            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('Stale Action Source')).toBeInTheDocument();
            });
            const sourceCard = screen.getByText('Stale Action Source').closest('div[class*="group"]') as HTMLElement;
            const syncButton = within(sourceCard).getByRole('button', { name: /sync/i });
            const disableButton = within(sourceCard).getByRole('button', { name: /disable/i });
            const editButton = within(sourceCard).getByRole('button', { name: /edit/i });
            const deleteButton = within(sourceCard).getByRole('button', { name: /delete/i });

            allowedActions.length = 0;

            await userEvent.click(editButton);
            expect(toast.error).toHaveBeenCalledWith('You do not have permission to edit this source.');
            await userEvent.click(deleteButton);
            expect(toast.error).toHaveBeenCalledWith('You do not have permission to delete this source.');
            await userEvent.click(syncButton);
            expect(toast.error).toHaveBeenCalledWith('You do not have permission to sync this source.');
            await userEvent.click(disableButton);
            expect(toast.error).toHaveBeenCalledWith(
                'You do not have permission to change this source status.'
            );
        });

        it('guards stale edit submissions when source edit permission is revoked mid-edit', async () => {
            const allowedActions = ['edit'];
            mockPipelineApi.getCloudIntegrations.mockResolvedValueOnce({ status: 200, data: [] });
            mockPipelineApi.getUserAtsSources.mockResolvedValueOnce({
                status: 200,
                data: [
                    {
                        id: 'source-edit-revoked',
                        tenant_id: 'tenant-1',
                        provider: 'greenhouse',
                        display_name: 'Revoked Edit Source',
                        status: 'active',
                        sync_interval_minutes: 120,
                        config: {},
                        capabilities: ['list_jobs'],
                        validation_status: 'pending',
                        last_validated_at: null,
                        last_error: null,
                        is_user_source: true,
                        owner_user_id: 'user-1',
                        source_url: 'https://boards.greenhouse.io/revoked',
                        created_at: null,
                        updated_at: null,
                        can_manage: true,
                        allowed_actions: allowedActions,
                    },
                ],
            });

            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('Revoked Edit Source')).toBeInTheDocument();
            });
            const sourceCard = screen.getByText('Revoked Edit Source').closest('div[class*="group"]') as HTMLElement;
            await userEvent.click(within(sourceCard).getByRole('button', { name: /edit/i }));

            allowedActions.length = 0;

            await userEvent.click(within(sourceCard).getByRole('button', { name: /save/i }));
            expect(toast.error).toHaveBeenCalledWith('You do not have permission to edit this source.');
            expect(mockPipelineApi.updateUserAtsSource).not.toHaveBeenCalled();
        });

        it('guards stale delete confirmations for user and workspace sources', async () => {
            const userAllowedActions = ['delete'];
            const workspaceAllowedActions = ['delete'];
            mockPipelineApi.getCloudIntegrations.mockResolvedValueOnce({
                status: 200,
                data: [
                    {
                        id: 'integration-delete-revoked',
                        tenant_id: 'tenant-1',
                        provider: 'ashby',
                        display_name: 'Workspace Delete Revoked',
                        status: 'active',
                        sync_interval_minutes: 120,
                        config: {},
                        capabilities: ['list_jobs'],
                        validation_status: 'pending',
                        last_validated_at: null,
                        last_error: null,
                        can_manage: true,
                        allowed_actions: workspaceAllowedActions,
                    },
                ],
            });
            mockPipelineApi.getUserAtsSources.mockResolvedValueOnce({
                status: 200,
                data: [
                    {
                        id: 'source-delete-revoked',
                        tenant_id: 'tenant-1',
                        provider: 'greenhouse',
                        display_name: 'User Delete Revoked',
                        status: 'active',
                        sync_interval_minutes: 120,
                        config: {},
                        capabilities: ['list_jobs'],
                        validation_status: 'pending',
                        last_validated_at: null,
                        last_error: null,
                        is_user_source: true,
                        owner_user_id: 'user-1',
                        source_url: 'https://boards.greenhouse.io/delete-revoked',
                        created_at: null,
                        updated_at: null,
                        can_manage: true,
                        allowed_actions: userAllowedActions,
                    },
                ],
            });

            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('User Delete Revoked')).toBeInTheDocument();
            });
            const userCard = screen.getByText('User Delete Revoked').closest('div[class*="group"]') as HTMLElement;
            await userEvent.click(within(userCard).getByRole('button', { name: /delete/i }));
            userAllowedActions.length = 0;
            await userEvent.click(screen.getByRole('button', { name: /delete source/i }));
            expect(toast.error).toHaveBeenCalledWith('You do not have permission to delete this source.');
            expect(mockPipelineApi.deleteUserAtsSource).not.toHaveBeenCalled();
            await userEvent.click(screen.getByRole('button', { name: /cancel/i }));

            const workspaceCard = screen.getByText('Workspace Delete Revoked').closest('div[class*="group"]') as HTMLElement;
            await userEvent.click(within(workspaceCard).getByRole('button', { name: /delete/i }));
            workspaceAllowedActions.length = 0;
            await userEvent.click(screen.getByRole('button', { name: /delete source/i }));
            expect(toast.error).toHaveBeenCalledWith('You do not have permission to delete this source.');
            expect(mockPipelineApi.deleteCloudIntegration).not.toHaveBeenCalled();
        });

        it('lets users update a managed ATS source name and sync interval', async () => {
            mockPipelineApi.getUserAtsSources.mockResolvedValue({
                status: 200,
                data: [
                    {
                        id: 'source-edit',
                        tenant_id: 'tenant-1',
                        provider: 'greenhouse',
                        display_name: 'Editable Source',
                        status: 'active',
                        sync_interval_minutes: 120,
                        config: {},
                        capabilities: ['list_jobs'],
                        validation_status: 'pending',
                        last_validated_at: null,
                        last_error: null,
                        is_user_source: true,
                        owner_user_id: 'user-1',
                        source_url: 'https://boards.greenhouse.io/editable',
                        created_at: null,
                        updated_at: null,
                    },
                ],
            });
            mockPipelineApi.updateUserAtsSource.mockResolvedValueOnce({
                data: {
                    id: 'source-edit',
                    tenant_id: 'tenant-1',
                    provider: 'greenhouse',
                    display_name: 'Renamed Source',
                    status: 'active',
                    sync_interval_minutes: 240,
                    config: {},
                    capabilities: ['list_jobs'],
                    validation_status: 'pending',
                    last_validated_at: null,
                    last_error: null,
                    is_user_source: true,
                    owner_user_id: 'user-1',
                    source_url: 'https://boards.greenhouse.io/editable',
                    created_at: null,
                    updated_at: null,
                },
            });

            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('Editable Source')).toBeInTheDocument();
            });
            const sourceCard = screen.getByText('Editable Source').closest('div[class*="group"]') as HTMLElement;

            await userEvent.click(within(sourceCard).getByRole('button', { name: /edit/i }));
            await userEvent.clear(within(sourceCard).getByLabelText('Name'));
            await userEvent.type(within(sourceCard).getByLabelText('Name'), 'Renamed Source');
            await userEvent.clear(within(sourceCard).getByLabelText('Sync minutes'));
            await userEvent.type(within(sourceCard).getByLabelText('Sync minutes'), '240');
            await userEvent.click(within(sourceCard).getByRole('button', { name: /save/i }));

            await waitFor(() => {
                expect(mockPipelineApi.updateUserAtsSource).toHaveBeenCalledWith('source-edit', {
                    display_name: 'Renamed Source',
                    sync_interval_minutes: 240,
                });
            });
            expect(toast.success).toHaveBeenCalledWith('Renamed Source updated');
        });

        it('validates managed source edits before sending updates', async () => {
            mockPipelineApi.getUserAtsSources.mockResolvedValue({
                status: 200,
                data: [
                    {
                        id: 'source-invalid-edit',
                        tenant_id: 'tenant-1',
                        provider: 'greenhouse',
                        display_name: 'Invalid Edit Source',
                        status: 'active',
                        sync_interval_minutes: 120,
                        config: {},
                        capabilities: ['list_jobs'],
                        validation_status: 'pending',
                        last_validated_at: null,
                        last_error: null,
                        is_user_source: true,
                        owner_user_id: 'user-1',
                        source_url: 'https://boards.greenhouse.io/invalid-edit',
                        created_at: null,
                        updated_at: null,
                    },
                ],
            });

            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('Invalid Edit Source')).toBeInTheDocument();
            });
            const sourceCard = screen.getByText('Invalid Edit Source').closest('div[class*="group"]') as HTMLElement;

            await userEvent.click(within(sourceCard).getByRole('button', { name: /edit/i }));
            await userEvent.clear(within(sourceCard).getByLabelText('Name'));
            await userEvent.click(within(sourceCard).getByRole('button', { name: /save/i }));
            expect(toast.error).toHaveBeenCalledWith('Source name cannot be blank.');

            await userEvent.type(within(sourceCard).getByLabelText('Name'), 'Invalid Edit Source');
            await userEvent.clear(within(sourceCard).getByLabelText('Careers URL'));
            await userEvent.type(within(sourceCard).getByLabelText('Careers URL'), 'https://careers.example.com/jobs');
            await userEvent.click(within(sourceCard).getByRole('button', { name: /save/i }));
            expect(toast.error).toHaveBeenCalledWith('Use a Greenhouse, Lever, or Ashby board URL.');
            expect(mockPipelineApi.updateUserAtsSource).not.toHaveBeenCalled();
        });

        it('validates managed source sync interval bounds before sending updates', async () => {
            mockPipelineApi.getUserAtsSources.mockResolvedValue({
                status: 200,
                data: [
                    {
                        id: 'source-invalid-interval',
                        tenant_id: 'tenant-1',
                        provider: 'greenhouse',
                        display_name: 'Invalid Interval Source',
                        status: 'active',
                        sync_interval_minutes: 120,
                        config: {},
                        capabilities: ['list_jobs'],
                        validation_status: 'pending',
                        last_validated_at: null,
                        last_error: null,
                        is_user_source: true,
                        owner_user_id: 'user-1',
                        source_url: 'https://boards.greenhouse.io/invalid-interval',
                        created_at: null,
                        updated_at: null,
                    },
                ],
            });

            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('Invalid Interval Source')).toBeInTheDocument();
            });
            const sourceCard = screen.getByText('Invalid Interval Source').closest('div[class*="group"]') as HTMLElement;

            await userEvent.click(within(sourceCard).getByRole('button', { name: /edit/i }));
            const syncInput = within(sourceCard).getByLabelText('Sync minutes');
            fireEvent.change(syncInput, { target: { value: '1' } });
            fireEvent.submit(syncInput.closest('form') as HTMLFormElement);
            expect(toast.error).toHaveBeenCalledWith('Sync interval must be between 5 and 1440 minutes.');
            expect(mockPipelineApi.updateUserAtsSource).not.toHaveBeenCalled();
        });

        it('lets users replace the ATS board for a managed source', async () => {
            mockPipelineApi.getUserAtsSources.mockResolvedValue({
                status: 200,
                data: [
                    {
                        id: 'source-edit-board',
                        tenant_id: 'tenant-1',
                        provider: 'greenhouse',
                        display_name: 'Editable Board',
                        status: 'active',
                        sync_interval_minutes: 120,
                        config: { board_token: 'old-board' },
                        capabilities: ['list_jobs'],
                        validation_status: 'pending',
                        last_validated_at: null,
                        last_error: null,
                        is_user_source: true,
                        owner_user_id: 'user-1',
                        source_url: 'https://boards.greenhouse.io/old-board',
                        created_at: null,
                        updated_at: null,
                    },
                ],
            });

            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('Editable Board')).toBeInTheDocument();
            });
            const sourceCard = screen.getByText('Editable Board').closest('div[class*="group"]') as HTMLElement;

            await userEvent.click(within(sourceCard).getByRole('button', { name: /edit/i }));
            await userEvent.clear(within(sourceCard).getByLabelText('Careers URL'));
            await userEvent.type(within(sourceCard).getByLabelText('Careers URL'), 'https://jobs.lever.co/new-board');
            await userEvent.selectOptions(within(sourceCard).getByLabelText('Provider'), 'lever');
            await userEvent.clear(within(sourceCard).getByLabelText('Board ID'));
            await userEvent.type(within(sourceCard).getByLabelText('Board ID'), 'new-board');
            await userEvent.click(within(sourceCard).getByRole('button', { name: /save/i }));

            await waitFor(() => {
                expect(mockPipelineApi.updateUserAtsSource).toHaveBeenCalledWith('source-edit-board', {
                    display_name: 'Editable Board',
                    source_url: 'https://jobs.lever.co/new-board',
                    provider: 'lever',
                    identifier: 'new-board',
                    providers: undefined,
                    sync_interval_minutes: 120,
                });
            });
        });

        it('lets users re-enable a disabled managed ATS source', async () => {
            mockPipelineApi.getUserAtsSources.mockResolvedValue({
                status: 200,
                data: [
                    {
                        id: 'source-disabled',
                        tenant_id: 'tenant-1',
                        provider: 'ashby',
                        display_name: 'Disabled Ashby',
                        status: 'disabled',
                        sync_interval_minutes: 240,
                        config: {},
                        capabilities: ['list_jobs'],
                        validation_status: 'pending',
                        last_validated_at: null,
                        last_error: null,
                        is_user_source: true,
                        owner_user_id: 'user-1',
                        source_url: 'https://jobs.ashbyhq.com/acme',
                        created_at: null,
                        updated_at: null,
                    },
                ],
            });

            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('Disabled Ashby')).toBeInTheDocument();
            });
            const sourceCard = screen.getByText('Disabled Ashby').closest('div[class*="group"]') as HTMLElement;

            expect(within(sourceCard).getByRole('button', { name: /sync/i })).toBeDisabled();
            await userEvent.click(within(sourceCard).getByRole('button', { name: /enable/i }));

            await waitFor(() => {
                expect(mockPipelineApi.updateUserAtsSource).toHaveBeenCalledWith('source-disabled', {
                    status: 'active',
                });
            });
        });

        it('surfaces managed ATS source action failures', async () => {
            mockPipelineApi.getUserAtsSources.mockResolvedValue({
                status: 200,
                data: [
                    {
                        id: 'source-errors',
                        tenant_id: 'tenant-1',
                        provider: 'greenhouse',
                        display_name: 'Error Source',
                        status: 'active',
                        sync_interval_minutes: 120,
                        config: {},
                        capabilities: ['list_jobs'],
                        validation_status: 'pending',
                        last_validated_at: null,
                        last_error: null,
                        is_user_source: true,
                        owner_user_id: 'user-1',
                        source_url: 'https://boards.greenhouse.io/acme',
                        created_at: null,
                        updated_at: null,
                    },
                ],
            });
            mockPipelineApi.syncUserAtsSource.mockRejectedValueOnce({
                response: { data: { message: 'sync offline' } },
            });
            mockPipelineApi.updateUserAtsSource.mockRejectedValueOnce({
                response: { data: { error: 'update rejected' } },
            });
            mockPipelineApi.deleteUserAtsSource.mockRejectedValueOnce(new Error('delete failed'));

            render(<DashboardControls />, { wrapper: createWrapper() });

            await waitFor(() => {
                expect(screen.getByText('Error Source')).toBeInTheDocument();
            });
            const sourceCard = screen.getByText('Error Source').closest('div[class*="group"]') as HTMLElement;

            await userEvent.click(within(sourceCard).getByRole('button', { name: /sync/i }));
            await waitFor(() => {
                expect(toast.error).toHaveBeenCalledWith('ATS source sync failed: sync offline');
            });

            await userEvent.click(within(sourceCard).getByRole('button', { name: /disable/i }));
            await waitFor(() => {
                expect(toast.error).toHaveBeenCalledWith('ATS source update failed: update rejected');
            });

            await userEvent.click(within(sourceCard).getByRole('button', { name: /delete/i }));
            await userEvent.click(screen.getByRole('button', { name: /delete source/i }));
            await waitFor(() => {
                expect(toast.error).toHaveBeenCalledWith('ATS source delete failed: delete failed');
            });
        });
    });
});
