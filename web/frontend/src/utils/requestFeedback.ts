/** Only backend-provided public messages and retry hints belong in UI feedback. */
export function requestErrorMessage(error: unknown, fallback: string): string {
    const detail = error as {
        message?: string;
        status?: number;
        warnings?: string[];
        retryable?: boolean;
        retry_after_seconds?: number | null;
    } | null;
    const message = detail?.message || detail?.warnings?.[0] || fallback;
    if (detail?.retryable === false) return message;
    const seconds = detail?.retry_after_seconds;
    if (seconds && seconds > 0 && Number.isFinite(seconds)) {
        const duration = seconds < 60 ? `${Math.ceil(seconds)}s` : `${Math.ceil(seconds / 60)} min`;
        return `${message} Try again in ${duration}.`;
    }
    if (detail?.status === 429 || detail?.retryable) return `${message} Try again later.`;
    return message;
}
