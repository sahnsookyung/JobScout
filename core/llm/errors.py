"""Safe, provider-independent failures for generated output."""

from urllib.parse import urlsplit


def is_local_llm_endpoint(base_url: str) -> bool:
    """Only explicit local endpoints can run without configured credentials."""
    try:
        url = urlsplit(base_url)
        return url.scheme in {"http", "https"} and url.hostname in {
            "localhost", "127.0.0.1", "::1", "host.docker.internal", "ollama",
        }
    except ValueError:
        return False


class LLMOutputTruncatedError(ValueError):
    """The provider stopped at its output limit; partial output is unusable."""

