import { useQuery, useQueryClient } from '@tanstack/react-query';
import { usePrivateMutation } from '@/hooks/usePrivateMutation';
import { pipelineApi } from '@/services/pipelineApi';
import { privateQuerySignal } from '@/services/queryClient';
import { usePipelineEvents } from './usePipelineEvents';
import { getResumeHash, getResume, saveResume } from '@/utils/indexedDB';
import { computeFileHash } from '@/utils/fileUtils';
import { requestErrorMessage } from '@/utils/requestFeedback';
import React from 'react';
import type { PipelineStatusResponse, ResumeStatusResponse } from '@/types/api';

async function pollResumeProcessing(taskId: string, scope: AbortSignal): Promise<ResumeStatusResponse | null> {
    const MAX_POLLS = 60; // 2 min @ 2 s/poll
    for (let i = 0; i < MAX_POLLS; i++) {
        await new Promise(r => setTimeout(r, 2000));
        scope.throwIfAborted();
        const resp = await pipelineApi.getResumeStatus(taskId);
        scope.throwIfAborted();
        const { status } = resp.data;
        if (status === 'completed' || status === 'failed' || status === 'cancelled') return resp.data;
    }
    return null;
}

export const usePipeline = () => {
    const queryClient = useQueryClient();
    // Keep the original scope through every await. A pending upload must
    // never resume its next storage or API step under another identity.
    const scope = privateQuerySignal();
    const [pendingTaskId, setPendingTaskId] = React.useState<string | null>(null);
    const [terminalStatus, setTerminalStatus] = React.useState<PipelineStatusResponse | null>(null);
    const [pendingResumeTaskId, setPendingResumeTaskId] = React.useState<string | null>(null);
    const [resumeFailure, setResumeFailure] = React.useState<ResumeStatusResponse | null>(null);
    const [resumeProgressError, setResumeProgressError] = React.useState<string | null>(null);
    const [isUploading, setIsUploading] = React.useState(false);
    const [isRunningPreflight, setIsRunningPreflight] = React.useState(false);

    const { data: activePipeline, isLoading } = useQuery<PipelineStatusResponse | null>({
        queryKey: ['pipeline', 'active'],
        queryFn: async () => {
            try {
                const response = await pipelineApi.getActivePipeline();
                return response.data ?? null;
            } catch {
                return null;
            }
        },
    });

    // Use pendingTaskId from mutation first, then fall back to activePipeline
    const taskIdForSSE = pendingTaskId ?? terminalStatus?.task_id ?? activePipeline?.task_id ?? null;
    const {
        status: sseStatus,
        connectionState,
        error: sseError,
        retry: retrySSE
    } = usePipelineEvents(taskIdForSSE);

    const trackTask = React.useCallback((taskId: string) => {
        setResumeFailure(null);
        setResumeProgressError(null);
        setTerminalStatus((previous) => previous?.task_id === taskId ? previous : null);
        setPendingTaskId(taskId);
    }, []);

    React.useEffect(() => {
        if (
            pendingTaskId === null
            && terminalStatus !== null
            && activePipeline?.task_id !== undefined
            && activePipeline.task_id !== terminalStatus.task_id
            && ['pending', 'running', 'cancellation_requested', 'persisting'].includes(activePipeline.status)
        ) {
            setTerminalStatus(null);
        }
    }, [activePipeline?.status, activePipeline?.task_id, pendingTaskId, terminalStatus]);

    const visibleTaskId = pendingTaskId ?? terminalStatus?.task_id ?? activePipeline?.task_id ?? null;
    const visibleSseStatus = sseStatus?.task_id === visibleTaskId ? sseStatus : null;
    const visibleTerminalStatus = terminalStatus?.task_id === visibleTaskId ? terminalStatus : null;
    const visibleActivePipeline = activePipeline?.task_id === visibleTaskId ? activePipeline : null;

    const optimisticPendingStatus = React.useMemo<PipelineStatusResponse | null>(() => {
        if (
            pendingTaskId === null
            || visibleSseStatus !== null
            || visibleActivePipeline !== null
            || connectionState === 'failed'
        ) {
            return null;
        }
        return {
            task_id: pendingTaskId,
            status: 'pending',
            step: 'initializing',
            phase: 'initializing',
            stats: {},
            warnings: [],
        };
    }, [connectionState, pendingTaskId, visibleActivePipeline, visibleSseStatus]);

    const effectiveStatus = visibleSseStatus
        ?? visibleTerminalStatus
        ?? visibleActivePipeline
        ?? optimisticPendingStatus;

    // Poll resume processing status after explicit upload with a background task
    const { data: resumeProcessingStatus, error: resumePollError } = useQuery({
        queryKey: ['resume', 'processing', pendingResumeTaskId],
        queryFn: async () => {
            const resp = await pipelineApi.getResumeStatus(pendingResumeTaskId!);
            return resp.data;
        },
        enabled: pendingResumeTaskId !== null,
        retry: false,
        refetchInterval: (query) => {
            const s = query.state.data?.status;
            return query.state.status === 'error' || s === 'completed' || s === 'failed' || s === 'cancelled'
                ? false : 2000;
        },
    });

    React.useEffect(() => {
        if (!pendingResumeTaskId || scope.aborted) return;
        if (resumePollError) {
            setResumeProgressError(requestErrorMessage(resumePollError, 'Unable to read resume progress.'));
            setPendingResumeTaskId(null);
            return;
        }
        if (resumeProcessingStatus?.status === 'failed' || resumeProcessingStatus?.status === 'cancelled') {
            setResumeFailure(resumeProcessingStatus);
            setPendingResumeTaskId(null);
            return;
        }
        if (resumeProcessingStatus?.matching_task_id) {
            trackTask(resumeProcessingStatus.matching_task_id);
            queryClient.invalidateQueries({ queryKey: ['pipeline', 'active'] });
        }
        if (resumeProcessingStatus?.status === 'completed') {
            setPendingResumeTaskId(null);
        }
    }, [
        queryClient,
        trackTask,
        pendingResumeTaskId,
        resumePollError,
        resumeProcessingStatus,
        scope,
    ]);

    const runPipelineMutation = usePrivateMutation({
        mutationFn: () => {
            scope.throwIfAborted();
            return pipelineApi.runMatching();
        },
        onSuccess: (response) => {
            if (response.data?.task_id) {
                trackTask(response.data.task_id);
            }
            queryClient.invalidateQueries({ queryKey: ['pipeline', 'active'] });
        },
        onError: (error: Error) => {
            console.error('[Pipeline] Failed to start matching:', error.message);
        },
    });

    const stopPipelineMutation = usePrivateMutation({
        mutationFn: () => {
            scope.throwIfAborted();
            return pipelineApi.stopMatching();
        },
        onError: (error: Error) => {
            console.error('[Pipeline] Failed to stop pipeline:', error.message);
        },
    });

    const clearTaskMutation = usePrivateMutation({
        mutationFn: async () => { },
    });

    const activeStatuses = new Set([
        'pending',
        'running',
        'cancellation_requested',
        'persisting',
    ]);

    React.useEffect(() => {
        if (
            visibleSseStatus?.status === 'completed' ||
            visibleSseStatus?.status === 'failed' ||
            visibleSseStatus?.status === 'cancelled'
        ) {
            queryClient.invalidateQueries({ queryKey: ['matches'] });
            queryClient.invalidateQueries({ queryKey: ['stats'] });
            queryClient.invalidateQueries({ queryKey: ['pipeline', 'active'] });
            setTerminalStatus(visibleSseStatus);
            setPendingTaskId((current) => current === visibleSseStatus.task_id ? null : current);
        }
    }, [queryClient, visibleSseStatus]);

    const handleClearTask = React.useCallback(() => {
        setPendingTaskId(null);
        setTerminalStatus(null);
        clearTaskMutation.mutate();
    }, [clearTaskMutation]);

    /**
     * Upload a resume file, persist it locally, and track any async processing task.
     */
    const uploadResume = React.useCallback(async (
        file: File
    ): Promise<{ alreadyExists: boolean; message: string }> => {
        setIsUploading(true);
        setResumeFailure(null);
        setResumeProgressError(null);
        try {
            const hash = await computeFileHash(file);
            scope.throwIfAborted();
            const preflight = (await pipelineApi.preflightResume(hash)).data;
            scope.throwIfAborted();
            await saveResume(file, hash, file.name, scope);
            scope.throwIfAborted();

            if (preflight.status === 'ready_already_known') {
                const selectResp = await pipelineApi.selectResume(hash, file.name);
                scope.throwIfAborted();
                if (selectResp.data.matching_task_id) {
                    trackTask(selectResp.data.matching_task_id);
                    queryClient.invalidateQueries({ queryKey: ['pipeline', 'active'] });
                }
                return {
                    alreadyExists: true,
                    message: selectResp.data.message || 'Resume already ready',
                };
            }

            if (preflight.status === 'processing_existing') {
                if (preflight.task_id) {
                    setPendingResumeTaskId(preflight.task_id);
                }
                return {
                    alreadyExists: false,
                    message: preflight.message,
                };
            }

            let uploadResp;
            if (preflight.status === 'failed_retryable' && preflight.upload_id) {
                uploadResp = await pipelineApi.retryResume(preflight.upload_id);
            } else {
                uploadResp = await pipelineApi.uploadResume(file, hash);
            }
            scope.throwIfAborted();

            if (uploadResp.data.success === false || uploadResp.data.status === 'failed') {
                throw new Error(uploadResp.data.failure?.user_message || uploadResp.data.message || 'Resume processing failed.');
            }
            if (uploadResp.data.task_id) {
                setPendingResumeTaskId(uploadResp.data.task_id);
            }
            if (uploadResp.data.matching_task_id) {
                trackTask(uploadResp.data.matching_task_id);
                queryClient.invalidateQueries({ queryKey: ['pipeline', 'active'] });
            }

            return {
                alreadyExists: uploadResp.data.status === 'ready',
                message: uploadResp.data.message || 'Resume uploaded successfully',
            };
        } finally {
            setIsUploading(false);
        }
    }, [queryClient, scope, trackTask]);

    /**
     * Run the matching pipeline using the backend eligibility decision as the source of truth.
     */
    const runPipeline = React.useCallback(async (onError?: (msg: string) => void) => {
        setIsRunningPreflight(true);
        try {
            if (pendingResumeTaskId) {
                onError?.('Resume is still being processed. Please wait a moment and try again.');
                return;
            }

            setResumeFailure(null);
            setResumeProgressError(null);
            scope.throwIfAborted();
            let eligibility = (await pipelineApi.getResumeEligibility()).data;
            scope.throwIfAborted();

            if (!eligibility.can_run && eligibility.task_id && ['extracting', 'extracted', 'embedding'].includes(eligibility.status)) {
                setPendingResumeTaskId(eligibility.task_id);
                onError?.(eligibility.message);
                return;
            }

            if (!eligibility.can_run && eligibility.status === 'missing') {
                const hash = await getResumeHash();
                scope.throwIfAborted();
                if (!hash) {
                    onError?.('No resume found in browser storage. Please upload a resume first.');
                    return;
                }

                const blob = await getResume(hash);
                scope.throwIfAborted();
                if (!blob) {
                    onError?.('Resume file not found in browser storage. Please re-upload.');
                    return;
                }

                const uploadResp = await pipelineApi.uploadResume(blob as File, hash);
                scope.throwIfAborted();
                if (uploadResp.data.success === false || uploadResp.data.status === 'failed') {
                    onError?.(uploadResp.data.failure?.user_message || uploadResp.data.message || 'Resume processing failed.');
                    return;
                }
                if (uploadResp.data.task_id) {
                    // The preflight owns this poll until it completes or hands off to the observer.
                    const resumeStatus = await pollResumeProcessing(uploadResp.data.task_id, scope);
                    scope.throwIfAborted();
                    if (!resumeStatus) {
                        setPendingResumeTaskId(uploadResp.data.task_id);
                        return;
                    }
                    if (resumeStatus.status === 'failed' || resumeStatus.status === 'cancelled') {
                        setResumeFailure(resumeStatus);
                        return;
                    }
                    if (resumeStatus.matching_task_id) {
                        trackTask(resumeStatus.matching_task_id);
                        queryClient.invalidateQueries({ queryKey: ['pipeline', 'active'] });
                        return;
                    }
                }
                if (uploadResp.data.matching_task_id) {
                    trackTask(uploadResp.data.matching_task_id);
                    queryClient.invalidateQueries({ queryKey: ['pipeline', 'active'] });
                    return;
                }
                eligibility = (await pipelineApi.getResumeEligibility()).data;
                scope.throwIfAborted();
            }

            if (!eligibility.can_run) {
                onError?.(eligibility.message);
                return;
            }

            await runPipelineMutation.mutateAsync();
        } catch (error) {
            if (scope.aborted) return;
            const msg = requestErrorMessage(error, 'Unknown error');
            onError?.(`Failed to start matching: ${msg}`);
        } finally {
            setIsRunningPreflight(false);
        }
    }, [pendingResumeTaskId, queryClient, runPipelineMutation, scope, trackTask]);

    return {
        activePipeline,
        status: effectiveStatus,
        connectionState,
        sseError,
        isLoading,
        runPipeline,
        runPipelineError: runPipelineMutation.error,
        stopPipeline: stopPipelineMutation.mutate,
        stopPipelineError: stopPipelineMutation.error,
        isRunning: effectiveStatus ? activeStatuses.has(effectiveStatus.status) : false,
        isStopping: stopPipelineMutation.isPending,
        clearTask: handleClearTask,
        uploadResume,
        isUploading,
        isPreparingResume: isRunningPreflight || pendingResumeTaskId !== null,
        resumeProcessingStep: resumeProcessingStatus?.step ?? null,
        resumeProcessingStatus: resumeProcessingStatus ?? resumeFailure,
        resumeProgressError,
        retrySSE,
    };
};
