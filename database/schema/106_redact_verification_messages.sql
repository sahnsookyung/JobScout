-- The verification link belongs only in the delivered message. Preserve the
-- audit and deduplication records, including all unrelated notification bodies.
UPDATE notification_tracker
SET body = NULL
WHERE event_type = 'email_override_verification'
  AND body IS NOT NULL;
