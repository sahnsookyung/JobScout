"""Explicit live check for the complete NVIDIA résumé request, persistence and exports."""

import json
import os
from io import BytesIO
from pathlib import Path
from time import monotonic
from uuid import uuid4

import pytest
from docx import Document
from redis import Redis
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from core.config_loader import NVIDIA_OPENAI_COMPATIBLE_BASE_URL, load_config
from core.resume_variants.generator import (
    build_evidence_map,
    validate_claim_sources,
    validate_resume_content_quality,
)
from core.resume_variants.llm_generator import build_resume_llm_generator
from core.resume_variants.quota import ResumeVariantQuota
from core.resume_variants.renderer import ResumeVariantRenderer
from core.resume_variants.service import ResumeVariantRequest, ResumeVariantService
from database.models import JobMatch, JobPost, StructuredResume, User


@pytest.mark.integration
@pytest.mark.db
@pytest.mark.redis
@pytest.mark.skipif(
    os.getenv("JOBSCOUT_LIVE_NVIDIA_RESUME") != "1", reason="Live NVIDIA résumé check is opt-in",
)
def test_live_nvidia_resume(
    test_database: str, redis_url: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("REDIS_URL", redis_url)
    monkeypatch.setenv("JOBSCOUT_OPS_ALERTS_ENABLED", "false")
    config = load_config().matching.resume_generation
    assert config.runtime.provider == "nvidia"
    assert (config.runtime.base_url or "").rstrip("/") == NVIDIA_OPENAI_COMPATIBLE_BASE_URL
    generator = build_resume_llm_generator(config)
    assert generator is not None, "Enable résumé generation and configure NVIDIA_API_KEY"

    # Use only the repository's synthetic fixture, never a user's uploaded résumé.
    fixture = Path(__file__).parents[1] / "fixtures/resumes/valid_resume.json"
    data = json.loads(fixture.read_text(encoding="utf-8"))
    owner, fingerprint = uuid4(), uuid4().hex
    job = JobPost(
        title="Backend Engineer", company="Example", canonical_fingerprint=uuid4().hex,
        description="Build Python and FastAPI services with Docker and AWS. Elm is a plus.",
    )
    engine = create_engine(test_database)
    try:
        with engine.connect() as connection, Redis.from_url(redis_url) as redis:
            # The service commits its own savepoint. Closing the outer transaction discards the data.
            connection.begin()
            with Session(connection, join_transaction_mode="create_savepoint") as db:
                db.add_all([User(id=owner, email=f"{owner}@example.test"), job])
                db.flush()
                match = JobMatch(owner_id=owner, job_post_id=job.id, resume_fingerprint=fingerprint)
                db.add_all([match, StructuredResume(
                    owner_id=owner, resume_fingerprint=fingerprint, extracted_data=data,
                )])
                db.flush()
                service = ResumeVariantService(
                    db, llm_generator=generator, quota=ResumeVariantQuota(client_factory=lambda: redis),
                )
                start = monotonic()
                result = service.create_for_match(
                    match_id=match.id, owner_id=owner, tenant_id=None, request=ResumeVariantRequest(),
                )
                assert monotonic() - start < 30, "Draft exceeded the browser timeout"
                assert not result.reused
                variant_id = result.variant.id
                db.expire_all()
                saved = service.get_variant(variant_id=variant_id, owner_id=owner, tenant_id=None)
                assert saved.generation_mode == generator.generation_mode, saved.warnings
                content = saved.content_json
                assert saved.evidence_map == build_evidence_map(content)
    finally:
        engine.dispose()

    assert content["generation"]["tailored"] is True
    assert content["generation"]["model"] == config.runtime.model
    assert content["generation"]["applied_claim_count"] > 0
    assert not validate_claim_sources(content)
    assert not validate_resume_content_quality(content)
    renderer = ResumeVariantRenderer()
    doc = Document(BytesIO(renderer.render_docx(content)))
    for text in (
        renderer.render_markdown(content).decode(),
        renderer.render_html(content).decode(),
        " ".join(p.text for p in doc.paragraphs),
    ):
        assert all(s in text for s in ("Alex Morgan", "FastAPI", "Acme Cloud", "Example University"))
        assert "Elm" not in text
