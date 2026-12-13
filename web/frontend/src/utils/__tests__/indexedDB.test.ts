/**
 * Unit tests for IndexedDB resume storage utilities.
 *
 * Run with: npm run test (Vitest)
 */

import { Blob as NodeBlob } from 'node:buffer';
import { webcrypto } from 'node:crypto';
import { IDBKeyRange, indexedDB as fakeIndexedDB } from 'fake-indexeddb';

import {
    deleteOwnerResumes,
    deleteResume,
    getResume,
    getResumeFilename,
    getResumeHash,
    hasResume,
    saveResume,
    setResumeOwnerContext,
} from '../indexedDB';
import { computeFileHash, validateFileSize } from '../fileUtils';
import { RESUME_MAX_SIZE, RESUME_MAX_SIZE_MB } from '@shared/constants';

// Polyfill crypto.subtle for JSDOM.
if (globalThis.crypto?.subtle === undefined) {
    Object.defineProperty(globalThis, 'crypto', { value: webcrypto });
}
vi.stubGlobal('indexedDB', fakeIndexedDB);
vi.stubGlobal('IDBKeyRange', IDBKeyRange);

describe('IndexedDB Resume Storage', () => {
    const testBlob = new NodeBlob(['test content'], {
        type: 'application/pdf',
    }) as unknown as Blob;
    const testHash = 'abc123def4567890';

    beforeEach(async () => {
        setResumeOwnerContext('test-owner');
        await deleteOwnerResumes();
    });

    afterEach(() => {
        setResumeOwnerContext(null);
    });

    describe('saveResume', () => {
        it('cannot recreate a cached file after logout and a new login', async () => {
            const scope = new AbortController();
            const saving = saveResume(testBlob, testHash, 'private.pdf', scope.signal);
            scope.abort();
            setResumeOwnerContext(null);
            setResumeOwnerContext('test-owner');
            await expect(saving).rejects.toMatchObject({ name: 'AbortError' });
            expect(await getResume(testHash)).toBeNull();
        });

        it('should save a resume to IndexedDB', async () => {
            await saveResume(testBlob, testHash);

            const stored = await getResume(testHash);
            expect(stored).not.toBeNull();
            expect(stored?.size).toBe(testBlob.size);
        });

        it('should overwrite existing resume with same hash', async () => {
            const newBlob = new NodeBlob(['new content'], {
                type: 'application/pdf',
            }) as unknown as Blob;

            await saveResume(testBlob, testHash);
            await saveResume(newBlob, testHash);

            const stored = await getResume(testHash);
            // Check actual content, not just size
            const text = await stored!.text();
            expect(text).toBe('new content');
        });

        it('should maintain only 1 entry (max entries)', async () => {
            const blob1 = new NodeBlob(['content 1'], {
                type: 'application/pdf',
            }) as unknown as Blob;
            const blob2 = new NodeBlob(['content 2'], {
                type: 'application/pdf',
            }) as unknown as Blob;
            const hash1 = 'hash1111111111111111';
            const hash2 = 'hash2222222222222222';

            await saveResume(blob1, hash1);
            await saveResume(blob2, hash2);

            // Verify only the newer entry remains
            const currentHash = await getResumeHash();
            expect(currentHash).toBe(hash2);

            // Verify old entry was evicted
            const oldEntry = await getResume(hash1);
            expect(oldEntry).toBeNull();
        });

        it('isolates identical resume hashes between owners', async () => {
            await saveResume(testBlob, testHash, 'owner-a.pdf');

            setResumeOwnerContext('other-owner');
            expect(await getResume(testHash)).toBeNull();
            await saveResume(
                new NodeBlob(['other content']) as unknown as Blob,
                testHash,
                'owner-b.pdf'
            );

            expect(await getResumeFilename()).toBe('owner-b.pdf');
            setResumeOwnerContext('test-owner');
            expect(await getResumeFilename()).toBe('owner-a.pdf');
        });
    });

    describe('getResume', () => {
        it('should retrieve stored resume by hash', async () => {
            await saveResume(testBlob, testHash);

            const retrieved = await getResume(testHash);
            expect(retrieved).not.toBeNull();
        });

        it('should return null for non-existent hash', async () => {
            // Use properly formatted 16-character hex string
            const retrieved = await getResume('0000000000000000');
            expect(retrieved).toBeNull();
        });

        it('returns null for entries at least four hours old', async () => {
            const now = Date.now();
            const dateNow = vi.spyOn(Date, 'now').mockReturnValue(now - 4 * 60 * 60 * 1000);
            await saveResume(testBlob, testHash);

            dateNow.mockReturnValue(now);

            expect(await getResume(testHash)).toBeNull();
        });
    });

    describe('getResumeHash', () => {
        it('should return the hash of stored resume', async () => {
            await saveResume(testBlob, testHash);

            const hash = await getResumeHash();
            expect(hash).toBe(testHash);
        });

        it('should return null when no resume stored', async () => {
            const hash = await getResumeHash();
            expect(hash).toBeNull();
        });
    });

    describe('hasResume', () => {
        it('should return true when resume exists', async () => {
            await saveResume(testBlob, testHash);

            expect(await hasResume()).toBe(true);
        });

        it('should return false when no resume exists', async () => {
            expect(await hasResume()).toBe(false);
        });
    });

    describe('deleteResume', () => {
        it('should delete stored resume', async () => {
            await saveResume(testBlob, testHash);
            await deleteResume(testHash);

            const retrieved = await getResume(testHash);
            expect(retrieved).toBeNull();
        });
    });
});

describe('File Hash Computation', () => {
    it('should compute SHA-256 hash of file content', async () => {
        const content = 'Hello, World!';
        const file = new File([content], 'test.txt', { type: 'text/plain' });

        const hash = await computeFileHash(file);

        expect(hash).toHaveLength(64);
        expect(hash).toMatch(/^[0-9a-f]+$/);
    });

    it('should produce deterministic hash', async () => {
        const content = 'Same content';
        const file1 = new File([content], 'test1.txt', { type: 'text/plain' });
        const file2 = new File([content], 'test2.txt', { type: 'text/plain' });

        const hash1 = await computeFileHash(file1);
        const hash2 = await computeFileHash(file2);

        expect(hash1).toBe(hash2);
    });

    it('should produce different hash for different content', async () => {
        // Use truly distinct content with different lengths
        const file1 = new File(['AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA'], 'test1.txt', { type: 'text/plain' });
        const file2 = new File(['BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB'], 'test2.txt', { type: 'text/plain' });

        const hash1 = await computeFileHash(file1);
        const hash2 = await computeFileHash(file2);

        expect(hash1).toHaveLength(64);
        expect(hash2).toHaveLength(64);
        expect(hash1).toMatch(/^[0-9a-f]+$/);
        expect(hash2).toMatch(/^[0-9a-f]+$/);
        expect(hash1).not.toBe(hash2);
    });
});

describe('File Size Validation', () => {
    it('should accept file under 2MB', () => {
        const file = new File(['small content'], 'small.pdf', { type: 'application/pdf' });

        const result = validateFileSize(file);

        expect(result.valid).toBe(true);
        expect(result.error).toBeUndefined();
    });

    it('should reject file over 2MB', () => {
        // Create a large file using Uint8Array to avoid string allocation issues
        const largeContent = new Uint8Array(RESUME_MAX_SIZE + 1);
        const file = new File([largeContent], 'large.pdf', { type: 'application/pdf' });

        const result = validateFileSize(file);

        expect(result.valid).toBe(false);
        expect(result.error).toContain(`${RESUME_MAX_SIZE_MB}MB`);
    });

    it('should accept file exactly at 2MB boundary', () => {
        const boundaryContent = new Uint8Array(RESUME_MAX_SIZE);
        const file = new File([boundaryContent], 'boundary.pdf', { type: 'application/pdf' });

        const result = validateFileSize(file);

        // At exactly 2MB should be valid (not exceeding)
        expect(result.valid).toBe(true);
    });
});
