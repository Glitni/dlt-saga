"""Configuration for API pipelines."""

import math
from dataclasses import dataclass, field, fields
from typing import Any, Dict, Optional

from dlt_saga.pipelines.base_config import BaseConfig
from dlt_saga.utility.secrets.secret_str import SecretStr, coerce_secret

_TOKEN_REQUEST_BODY_FORMATS = ("json", "form")


@dataclass
class TokenRequest:
    """The request that obtains the access token for ``auth_type: token_request``.

    Sent as a POST before the first data request. String values in ``body`` and
    ``headers`` may be secret URIs; they are resolved when the request is sent.
    """

    url: str = field(
        default="",
        metadata={
            "description": "Absolute URL of the token endpoint",
            "format": "uri",
            "required": True,
        },
    )
    body: Optional[Dict[str, Any]] = field(
        default=None,
        metadata={
            "description": "Request body, sent in the encoding set by body_format. "
            "String values may be secret URIs "
            "(e.g. 'googlesecretmanager::<project>::<name>', 'env_secret::<VAR>')."
        },
    )
    body_format: str = field(
        default="json",
        metadata={
            "description": "How body is encoded: 'json' (default) or 'form' "
            "(application/x-www-form-urlencoded)",
            "enum": list(_TOKEN_REQUEST_BODY_FORMATS),
        },
    )
    headers: Optional[Dict[str, str]] = field(
        default=None,
        metadata={
            "description": "Headers sent with the token request. Values may be "
            "secret URIs."
        },
    )
    token_path: str = field(
        default="access_token",
        metadata={
            "description": "Dot path to the token in the JSON response "
            "(e.g. 'access_token', 'data.token'). Not used when the response is "
            "the token itself (a bare JSON string)."
        },
    )

    @classmethod
    def from_value(cls, value: Any) -> "TokenRequest":
        """Build a token request from its config mapping."""
        if isinstance(value, cls):
            return value
        if not isinstance(value, dict):
            raise ValueError(
                "auth_token_request must be a mapping with at least 'url', "
                f"got {type(value).__name__}"
            )
        known = [f.name for f in fields(cls)]
        unknown = sorted(set(value) - set(known))
        if unknown:
            raise ValueError(
                f"auth_token_request has unknown key(s) {unknown}; valid keys: {known}"
            )
        return cls(**value)

    def __post_init__(self):
        """Validate the token request."""
        if not isinstance(self.url, str) or not self.url.startswith(
            ("http://", "https://")
        ):
            raise ValueError(
                "auth_token_request.url is required and must start with http:// "
                f"or https://, got '{self.url}'"
            )
        if self.body is not None and not isinstance(self.body, dict):
            raise ValueError("auth_token_request.body must be a mapping")
        if self.body_format not in _TOKEN_REQUEST_BODY_FORMATS:
            raise ValueError(
                "auth_token_request.body_format must be one of "
                f"{_TOKEN_REQUEST_BODY_FORMATS}, got '{self.body_format}'"
            )
        if self.headers is not None and not isinstance(self.headers, dict):
            raise ValueError("auth_token_request.headers must be a mapping")
        if not isinstance(self.token_path, str) or not self.token_path:
            raise ValueError("auth_token_request.token_path must be a non-empty string")


@dataclass
class RateLimit:
    """The request rate an API allows, which the pipeline stays under.

    A request may be sent when fewer than ``requests`` earlier requests are in
    flight or got their response within the last ``per_seconds``.
    """

    requests: int = field(
        metadata={
            "description": "Maximum number of requests in any window of per_seconds"
        },
    )
    per_seconds: float = field(
        metadata={"description": "Length of the window in seconds"},
    )

    @classmethod
    def from_value(cls, value: Any) -> "RateLimit":
        """Build a rate limit from its config mapping."""
        if isinstance(value, cls):
            return value
        if not isinstance(value, dict):
            raise ValueError(
                "rate_limit must be a mapping with 'requests' and 'per_seconds', "
                f"got {type(value).__name__}"
            )
        known = [f.name for f in fields(cls)]
        unknown = sorted(set(value) - set(known))
        if unknown:
            raise ValueError(
                f"rate_limit has unknown key(s) {unknown}; valid keys: {known}"
            )
        missing = [key for key in known if key not in value]
        if missing:
            raise ValueError(f"rate_limit requires {missing}")
        return cls(**value)

    def __post_init__(self):
        """Validate the rate limit."""
        if (
            not isinstance(self.requests, int)
            or isinstance(self.requests, bool)
            or self.requests < 1
        ):
            raise ValueError(
                f"rate_limit.requests must be an integer >= 1, got {self.requests!r}"
            )
        if (
            not isinstance(self.per_seconds, (int, float))
            or isinstance(self.per_seconds, bool)
            or not math.isfinite(self.per_seconds)
            or self.per_seconds <= 0
        ):
            raise ValueError(
                "rate_limit.per_seconds must be a finite number > 0, "
                f"got {self.per_seconds!r}"
            )


@dataclass
class ApiConfig(BaseConfig):
    """Configuration for API source.

    Authentication credentials can be:
    - Plain values: auth_token: "my_api_key"
    - Secret URIs: auth_token: "googlesecretmanager::project::secret-name"
    - From an environment variable: auth_token: "env_secret::API_KEY"
    """

    # API endpoint details (required, validated in __post_init__)
    base_url: str = field(
        default="",
        metadata={
            "description": "Base URL of the API (e.g., 'https://api.example.com')",
            "format": "uri",
            "required": True,
        },
    )
    endpoint: str = field(
        default="",
        metadata={
            "description": "API endpoint path (e.g., '/v1/users', '/data')",
            "required": True,
        },
    )

    # HTTP method
    method: str = field(
        default="GET",
        metadata={
            "description": "HTTP method to use",
            "enum": ["GET", "POST", "PUT", "PATCH", "DELETE"],
        },
    )

    # Query parameters
    query_params: Optional[Dict[str, Any]] = field(
        default=None,
        metadata={"description": "Query parameters to send with the request"},
    )

    # Request body (JSON payload for POST/PUT/PATCH)
    body: Optional[Dict[str, Any]] = field(
        default=None,
        metadata={
            "description": "JSON request body sent as the payload (typically with "
            "method POST/PUT/PATCH). Serialized to JSON with Content-Type "
            "application/json."
        },
    )

    # Authentication (flat structure)
    auth_type: Optional[str] = field(
        default="none",
        metadata={
            "description": "Authentication type",
            "enum": ["none", "api_key", "bearer", "basic", "token_request"],
        },
    )
    auth_token: Optional[SecretStr] = field(
        default=None,
        metadata={"description": "API token or bearer token"},
    )
    auth_token_request: Optional[TokenRequest] = field(
        default=None,
        metadata={
            "description": "The request that returns an access token "
            "(auth_type: token_request). The token is requested before the first "
            "data request, sent as 'Authorization: Bearer <token>' (or in "
            "auth_header_name when set), and requested again when the API "
            "answers 401."
        },
    )
    auth_header_name: Optional[str] = field(
        default=None,
        metadata={
            "description": "Custom header name for authentication (default: "
            "X-API-Key for api_key). With token_request, the header that carries "
            "the token as-is instead of 'Authorization: Bearer <token>'."
        },
    )
    auth_location: str = field(
        default="header",
        metadata={
            "description": "Where an api_key credential is sent: 'header' (default) "
            "or 'query' (as the query parameter named by auth_param_name)",
            "enum": ["header", "query"],
        },
    )
    auth_param_name: Optional[str] = field(
        default=None,
        metadata={
            "description": "Query parameter name for the API key "
            "(required with auth_location: query, e.g. 'api_key')"
        },
    )
    auth_username: Optional[SecretStr] = field(
        default=None,
        metadata={
            "description": "Username for HTTP Basic authentication (auth_type: basic). "
            "Accepts a plain value or a secret URI."
        },
    )
    auth_password: Optional[SecretStr] = field(
        default=None,
        metadata={
            "description": "Password for HTTP Basic authentication (auth_type: basic). "
            "Accepts a plain value or a secret URI."
        },
    )

    # Response processing
    response_path: Optional[str] = field(
        default=None,
        metadata={
            "description": "JSON path to extract data from response (e.g., 'data.users', 'results')"
        },
    )

    # Request headers (additional custom headers)
    headers: Optional[Dict[str, str]] = field(
        default=None,
        metadata={"description": "Additional custom headers to send with the request"},
    )

    # Timeout for requests
    timeout: int = field(
        default=30, metadata={"description": "Request timeout in seconds"}
    )

    # dlt normalization settings
    max_table_nesting: int = field(
        default=0,
        metadata={
            "description": "dlt normalization setting (0=store nested data as JSON, >0=create child tables)"
        },
    )

    # Rate limiting and retry configuration
    max_retries: int = field(
        default=3,
        metadata={
            "description": "Maximum number of retries for transient failures (HTTP 429 "
            "and 5xx, timeouts, connection errors, incomplete responses)"
        },
    )
    retry_backoff_base: int = field(
        default=2,
        metadata={
            "description": "Exponential backoff between retries: waits are "
            "base/2 * 2^n seconds (1s, 2s, 4s at the default of 2). A wait the "
            "server asks for takes precedence (capped at 300s): a Retry-After "
            "header, or on a 429 without one the reset time of the exhausted "
            "limit in RateLimit-Reset, X-RateLimit-Reset or X-Rate-Limit-Reset."
        },
    )
    page_delay: float = field(
        default=0.0,
        metadata={
            "description": "Delay in seconds between paginated requests (0 = no delay). "
            "Use this to prevent rate limiting when fetching many pages."
        },
    )
    rate_limit: Optional[RateLimit] = field(
        default=None,
        metadata={
            "description": "The request rate the API allows, e.g. {requests: 10, "
            "per_seconds: 10}. Requests wait for a free slot instead of running "
            "into 429s: a request is sent when fewer than 'requests' earlier "
            "requests are in flight or got their response within the last "
            "'per_seconds'. Applies to every request the pipeline sends, retries "
            "and token requests included, across its threads. Retries on 429 "
            "still apply."
        },
    )

    # Pagination configuration (optional — omit for single-request endpoints)
    pagination: Optional[Dict[str, Any]] = field(
        default=None,
        metadata={
            "description": (
                "Pagination configuration. Supported types: "
                "offset, page, cursor, next_url. "
                "Example: {type: offset, limit: 100, offset_param: offset, limit_param: limit}. "
                "Optional stop_path (a dot-path to an end-of-pagination flag in the "
                "response) stops pagination early — with stop_value it stops when the "
                "value equals it (e.g. has_more: false), otherwise when the value is truthy "
                "(e.g. is_last: true). Useful for APIs that return a cursor/URL past the last page."
            ),
        },
    )

    def __post_init__(self):
        """Validate configuration after initialization."""
        # Call parent __post_init__ first
        super().__post_init__()

        # Coerce credential fields to SecretStr and validate the auth block.
        self._normalize_and_validate_auth()

        # Validate required fields
        if not self.base_url:
            raise ValueError("base_url is required for API pipelines")
        if self.base_url and not self.base_url.startswith(("http://", "https://")):
            raise ValueError(
                f"base_url must start with http:// or https://, got '{self.base_url}'"
            )
        if not self.endpoint:
            raise ValueError("endpoint is required for API pipelines")

        self._validate_numeric_bounds()
        if self.rate_limit is not None:
            self.rate_limit = RateLimit.from_value(self.rate_limit)

        if self.pagination:
            _validate_pagination(self.pagination)

    def _validate_numeric_bounds(self) -> None:
        """Validate the numeric settings."""
        if self.timeout < 1:
            raise ValueError(f"timeout must be >= 1, got {self.timeout}")
        if self.max_table_nesting < 0:
            raise ValueError(
                f"max_table_nesting must be >= 0, got {self.max_table_nesting}"
            )
        if self.max_retries < 0:
            raise ValueError(f"max_retries must be >= 0, got {self.max_retries}")
        if self.retry_backoff_base < 1:
            raise ValueError(
                f"retry_backoff_base must be >= 1, got {self.retry_backoff_base}"
            )
        if self.page_delay < 0:
            raise ValueError(f"page_delay must be >= 0, got {self.page_delay}")

    def _normalize_and_validate_auth(self) -> None:
        """Coerce credential fields to SecretStr and validate the auth block."""
        self.auth_token = coerce_secret(self.auth_token)
        self.auth_username = coerce_secret(self.auth_username)
        self.auth_password = coerce_secret(self.auth_password)

        # HTTP Basic auth needs both halves of the credential.
        if self.auth_type == "basic" and not (
            self.auth_username and self.auth_password
        ):
            raise ValueError(
                "auth_type 'basic' requires both auth_username and auth_password"
            )

        self._normalize_token_request()
        self._validate_auth_location()

    def _normalize_token_request(self) -> None:
        """Build and validate ``auth_token_request`` for ``auth_type: token_request``."""
        if self.auth_type == "token_request":
            if self.auth_token_request is None:
                raise ValueError(
                    "auth_type 'token_request' requires auth_token_request "
                    "(the request that returns the token, at least its url)"
                )
            self.auth_token_request = TokenRequest.from_value(self.auth_token_request)
        elif self.auth_token_request is not None:
            raise ValueError(
                "auth_token_request only applies with auth_type 'token_request' "
                f"(got '{self.auth_type}')"
            )

    def _validate_auth_location(self) -> None:
        """Validate api_key placement (header vs. query parameter)."""
        if self.auth_location not in ("header", "query"):
            raise ValueError(
                f"auth_location must be 'header' or 'query', got '{self.auth_location}'"
            )
        if self.auth_location == "header":
            if self.auth_param_name:
                raise ValueError(
                    "auth_param_name only applies with auth_location: query "
                    "(the API key is otherwise sent as a header)"
                )
            return

        if self.auth_type != "api_key":
            raise ValueError(
                "auth_location: query is only supported for auth_type 'api_key' "
                f"(got '{self.auth_type}')"
            )
        if not self.auth_param_name:
            raise ValueError(
                "auth_location: query requires auth_param_name "
                "(the query parameter the API reads the key from, e.g. 'api_key')"
            )
        if self.auth_header_name:
            raise ValueError(
                "auth_header_name does not apply with auth_location: query; "
                "use auth_param_name for the query parameter name"
            )
        if self.query_params and self.auth_param_name in self.query_params:
            raise ValueError(
                f"query_params already sets '{self.auth_param_name}', which "
                "auth_param_name reserves for the API key; remove it from query_params"
            )


_VALID_PAGINATION_TYPES = ("offset", "page", "cursor", "next_url")


def _validate_pagination(pagination: Dict[str, Any]) -> None:
    """Validate pagination configuration dict."""
    ptype = pagination.get("type")
    if not ptype:
        raise ValueError("pagination.type is required (offset, page, cursor, next_url)")
    if ptype not in _VALID_PAGINATION_TYPES:
        raise ValueError(
            f"pagination.type must be one of {_VALID_PAGINATION_TYPES}, got '{ptype}'"
        )
    if ptype in ("offset", "page") and not pagination.get("limit"):
        raise ValueError(f"pagination.limit is required for type '{ptype}'")
    if ptype == "cursor" and not pagination.get("cursor_path"):
        raise ValueError("pagination.cursor_path is required for type 'cursor'")
    if ptype == "next_url" and not pagination.get("next_url_path"):
        raise ValueError("pagination.next_url_path is required for type 'next_url'")

    # Optional explicit end-of-pagination flag (all strategies).
    stop_path = pagination.get("stop_path")
    if stop_path is not None and not isinstance(stop_path, str):
        raise ValueError(
            "pagination.stop_path must be a string (a dot-path into the response)"
        )
    if "stop_value" in pagination and not stop_path:
        raise ValueError("pagination.stop_value requires pagination.stop_path")
