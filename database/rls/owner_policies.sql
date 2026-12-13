-- One-time, opt-in installation for a separately provisioned hosted database.
-- Run inside one administrator transaction, never as a runtime role. See README.
-- Do not combine with an existing cloud activation migration.
CREATE SCHEMA jobscout_rls;
REVOKE ALL ON SCHEMA jobscout_rls FROM PUBLIC;
CREATE TABLE jobscout_rls.context_key (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    secret bytea NOT NULL CHECK (octet_length(secret) >= 32)
);
REVOKE ALL ON jobscout_rls.context_key FROM PUBLIC;

-- Only authenticated server code knows the key. Return no identity on missing,
-- incomplete or altered settings. The empty tenant denotes the global catalog.
CREATE FUNCTION jobscout_rls.identity() RETURNS uuid[]
LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
    u text := current_setting('jobscout.user_id', true);
    t text := current_setting('jobscout.tenant_id', true);
    sig text := current_setting('jobscout.context_signature', true);
    expected text;
BEGIN
    IF u IS NULL OR t IS NULL OR sig IS NULL OR length(sig) <> 64 THEN
        RETURN NULL;
    END IF;
    SELECT encode(public.hmac(
        convert_to('jobscout-rls-v1|' || length(u) || ':' || u || '|' || length(t) || ':' || t,
                   'UTF8'), k.secret, 'sha256'), 'hex')
      INTO expected FROM jobscout_rls.context_key k;
    IF expected IS NULL OR sig <> expected THEN
        RETURN NULL;
    END IF;
    RETURN ARRAY[nullif(u, '')::uuid, nullif(t, '')::uuid];
EXCEPTION WHEN invalid_text_representation THEN
    RETURN NULL;
END
$fn$;
REVOKE ALL ON FUNCTION jobscout_rls.identity() FROM PUBLIC;

-- Do not silently OR these rules with other permissive policies.
DO $install$
DECLARE
    relation_name text;
BEGIN
    FOREACH relation_name IN ARRAY ARRAY[
        'users','user_auth_identity','user_files','user_feature_capability',
        'candidate_preferences','structured_resume','resume_processing_state',
        'resume_upload','resume_section_embedding','resume_evidence_unit_embedding',
        'job_match','job_match_requirement','match_selection_run','match_selection_item',
        'llm_match_evaluation','resume_variant','notification_tracker',
        'user_notification_settings','user_notification_channel','pipeline_run',
        'pipeline_run_stage','job_post','job_post_source','job_requirement_unit',
        'job_requirement_unit_embedding','job_offerings_profile','job_benefit','tenant'
    ] LOOP
        IF EXISTS (SELECT FROM pg_catalog.pg_policies
                    WHERE schemaname = 'public' AND tablename = relation_name) THEN
            RAISE EXCEPTION 'Existing policies on %', relation_name;
        END IF;
        EXECUTE format('ALTER TABLE public.%I ENABLE ROW LEVEL SECURITY', relation_name);
        EXECUTE format('ALTER TABLE public.%I FORCE ROW LEVEL SECURITY', relation_name);
    END LOOP;

    FOREACH relation_name IN ARRAY ARRAY[
        'user_files','candidate_preferences','structured_resume','resume_processing_state',
        'resume_upload','resume_section_embedding','resume_evidence_unit_embedding',
        'user_notification_settings','user_notification_channel'
    ] LOOP
        EXECUTE format('CREATE POLICY own_rows ON public.%I USING
            (owner_id = (SELECT (jobscout_rls.identity())[1]))', relation_name);
    END LOOP;
END
$install$;

-- Provisioning, grants and retention are privileged operations. Authentication
-- and capability rows are read-only to ordinary request and worker sessions.
CREATE POLICY own_user ON public.users FOR SELECT
    USING (id = (SELECT (jobscout_rls.identity())[1]));
CREATE POLICY own_identity ON public.user_auth_identity FOR SELECT
    USING (user_id = (SELECT (jobscout_rls.identity())[1]));
CREATE POLICY own_capabilities ON public.user_feature_capability FOR SELECT
    USING (owner_id = (SELECT (jobscout_rls.identity())[1]));
CREATE POLICY current_tenant ON public.tenant FOR SELECT
    USING (id = (SELECT (jobscout_rls.identity())[2]));

-- Shared rows are readable, but only workspace-local rows can be changed.
CREATE POLICY visible_jobs ON public.job_post FOR SELECT USING (
    (SELECT jobscout_rls.identity()) IS NOT NULL
    AND (tenant_id IS NULL OR tenant_id = (SELECT (jobscout_rls.identity())[2]))
);
CREATE POLICY workspace_jobs ON public.job_post USING (
    (SELECT jobscout_rls.identity()) IS NOT NULL
    AND tenant_id IS NOT DISTINCT FROM (SELECT (jobscout_rls.identity())[2])
);
CREATE POLICY visible_sources ON public.job_post_source FOR SELECT USING (
    EXISTS (SELECT FROM public.job_post j WHERE j.id = job_post_id
            AND j.tenant_id IS NOT DISTINCT FROM job_post_source.tenant_id)
);
CREATE POLICY workspace_sources ON public.job_post_source USING (
    (SELECT jobscout_rls.identity()) IS NOT NULL
    AND tenant_id IS NOT DISTINCT FROM (SELECT (jobscout_rls.identity())[2])
    AND EXISTS (SELECT FROM public.job_post j WHERE j.id = job_post_id
                AND j.tenant_id IS NOT DISTINCT FROM job_post_source.tenant_id)
);
-- A visible parent can be shared. Only write children in its exact scope.
CREATE POLICY visible_requirements ON public.job_requirement_unit FOR SELECT
    USING (EXISTS (SELECT FROM public.job_post j WHERE j.id = job_post_id));
CREATE POLICY workspace_requirements ON public.job_requirement_unit USING (
    EXISTS (SELECT FROM public.job_post j WHERE j.id = job_post_id
            AND j.tenant_id IS NOT DISTINCT FROM (SELECT (jobscout_rls.identity())[2]))
);
CREATE POLICY visible_vectors ON public.job_requirement_unit_embedding FOR SELECT
    USING (EXISTS (SELECT FROM public.job_requirement_unit r WHERE r.id = job_requirement_unit_id));
CREATE POLICY workspace_vectors ON public.job_requirement_unit_embedding USING (
    EXISTS (SELECT FROM public.job_requirement_unit r JOIN public.job_post j ON j.id = r.job_post_id
            WHERE r.id = job_requirement_unit_id
            AND j.tenant_id IS NOT DISTINCT FROM (SELECT (jobscout_rls.identity())[2]))
);
CREATE POLICY visible_profiles ON public.job_offerings_profile FOR SELECT
    USING (EXISTS (SELECT FROM public.job_post j WHERE j.id = job_post_id));
CREATE POLICY workspace_profiles ON public.job_offerings_profile USING (
    EXISTS (SELECT FROM public.job_post j WHERE j.id = job_post_id
            AND j.tenant_id IS NOT DISTINCT FROM (SELECT (jobscout_rls.identity())[2]))
);
CREATE POLICY visible_benefits ON public.job_benefit FOR SELECT
    USING (EXISTS (SELECT FROM public.job_post j WHERE j.id = job_post_id));
CREATE POLICY workspace_benefits ON public.job_benefit USING (
    EXISTS (SELECT FROM public.job_post j WHERE j.id = job_post_id
            AND j.tenant_id IS NOT DISTINCT FROM (SELECT (jobscout_rls.identity())[2]))
);

-- PostgreSQL applies each ALL policy's USING expression to writes as well.
CREATE POLICY own_matches ON public.job_match USING (
    owner_id = (SELECT (jobscout_rls.identity())[1])
    AND (tenant_id IS NULL OR tenant_id = (SELECT (jobscout_rls.identity())[2]))
    AND EXISTS (SELECT FROM public.job_post j WHERE j.id = job_post_id
                AND (j.tenant_id IS NULL OR j.tenant_id = job_match.tenant_id))
);
CREATE POLICY own_requirements ON public.job_match_requirement USING (
    EXISTS (SELECT FROM public.job_match m JOIN public.job_requirement_unit r
            ON r.job_post_id = m.job_post_id WHERE m.id = job_match_id
            AND r.id = job_requirement_unit_id)
);
CREATE POLICY own_selections ON public.match_selection_run USING (
    owner_id = (SELECT (jobscout_rls.identity())[1])
    AND tenant_id IS NOT DISTINCT FROM (SELECT (jobscout_rls.identity())[2])
);
CREATE POLICY own_selection_items ON public.match_selection_item USING (
    EXISTS (SELECT FROM public.match_selection_run s JOIN public.job_match m
            ON m.owner_id = s.owner_id AND m.resume_fingerprint = s.resume_fingerprint
            WHERE s.id = selection_run_id AND m.id = job_match_id)
);
CREATE POLICY own_runs ON public.pipeline_run USING (
    owner_id = (SELECT (jobscout_rls.identity())[1])
    AND tenant_id IS NOT DISTINCT FROM (SELECT (jobscout_rls.identity())[2])
);
CREATE POLICY own_stages ON public.pipeline_run_stage
    USING (EXISTS (SELECT FROM public.pipeline_run p WHERE p.id = run_id));
CREATE POLICY own_evaluations ON public.llm_match_evaluation USING (
    owner_id = (SELECT (jobscout_rls.identity())[1])
    AND tenant_id IS NOT DISTINCT FROM (SELECT (jobscout_rls.identity())[2])
    AND EXISTS (SELECT FROM public.job_post j WHERE j.id = job_post_id)
    AND (job_match_id IS NULL OR EXISTS (SELECT FROM public.job_match m
        WHERE m.id = job_match_id AND m.job_post_id = llm_match_evaluation.job_post_id
        AND m.resume_fingerprint = llm_match_evaluation.resume_fingerprint))
);
CREATE POLICY own_variants ON public.resume_variant USING (
    owner_id = (SELECT (jobscout_rls.identity())[1])
    AND tenant_id IS NOT DISTINCT FROM (SELECT (jobscout_rls.identity())[2])
    AND EXISTS (SELECT FROM public.job_match m WHERE m.id = match_id
                AND m.job_post_id = resume_variant.job_post_id
                AND m.resume_fingerprint = resume_variant.resume_fingerprint)
);
CREATE POLICY own_notifications ON public.notification_tracker USING (
    owner_id = (SELECT (jobscout_rls.identity())[1])
    AND ((event_data->>'tenant_id') IS NOT DISTINCT FROM (SELECT (jobscout_rls.identity())[2]::text)
         OR (event_data->>'tenant_id' IS NULL AND job_match_id IS NOT NULL))
    AND (job_match_id IS NULL OR EXISTS (SELECT FROM public.job_match m WHERE m.id = job_match_id))
);
